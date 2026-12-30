// Command cmotion-gate is the fail-closed admission fixture for a single
// disposable K3s server. It holds no cluster credentials, starts no workloads,
// and listens only on the API server's loopback interface.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log"
	"maps"
	"math/big"
	"net"
	"net/http"
	"os"
	"regexp"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/admission"
)

const (
	namespace = "motion-runtime"
	config    = "/run/cmotion/admission.json"
	cert      = "/run/cmotion/admission.crt"
)

type owner struct{ Kind, Name, UID string }
type reservation struct {
	ServiceAccountUID, Tx string
	App, Node, Hostname   string
	Owner                 owner
	Revision, Slot        string
	NodeSelector          map[string]string
}
type request struct {
	UserInfo                               admission.Caller
	UID, Namespace, Operation, SubResource string
	DryRun                                 bool
	Resource                               struct{ Group, Version, Resource string }
	Object                                 struct {
		Metadata struct {
			Namespace, Name     string
			Labels, Annotations map[string]string
			OwnerReferences     []struct {
				owner
				APIVersion string
				Controller bool
			}
		}
		Spec struct {
			Hostname                                                                         string
			NodeName, RuntimeClassName, RestartPolicy, SchedulerName                         string
			NodeSelector                                                                     map[string]string
			SchedulingGates, ReadinessGates, Containers, InitContainers, EphemeralContainers []any
			HostNetwork, HostPID, HostIPC, ShareProcessNamespace, SetHostnameAsFQDN          bool
			AutomountServiceAccountToken                                                     *bool
		}
	}
}

var dnsLabel = regexp.MustCompile("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")

func (r reservation) patch(q request) ([]byte, error) {
	m, s := q.Object.Metadata, q.Object.Spec
	if q.UID == "" || q.Operation != "CREATE" || q.Namespace != namespace || m.Namespace != namespace || q.SubResource != "" ||
		q.Resource.Group != "" || q.Resource.Version != "v1" || q.Resource.Resource != "pods" ||
		r.App == "" || m.Labels["app"] != r.App || r.Node != "worker-a" && r.Node != "worker-b" ||
		r.Owner.Kind != "ReplicaSet" && r.Owner.Kind != "StatefulSet" || r.Owner.Name == "" || r.Owner.UID == "" || len(m.OwnerReferences) != 1 {
		return nil, errors.New("unreserved replacement")
	}
	marker := admission.Marker(r.ServiceAccountUID, r.Tx, q.DryRun)
	if _, exists := m.Annotations[admission.Annotation]; exists || marker == "" ||
		!q.UserInfo.Authorized(r.Owner.Kind, r.ServiceAccountUID, q.DryRun, m.Name == r.App+"-probe") {
		return nil, errors.New("unexpected creator, reservation or admission marker")
	}
	o := m.OwnerReferences[0]
	if !o.Controller || o.APIVersion != "apps/v1" || o.owner != r.Owner ||
		s.NodeName != "" || s.RuntimeClassName != "" || s.SchedulerName != "default-scheduler" || s.RestartPolicy != "Always" ||
		len(s.Containers) != 1 || !maps.Equal(s.NodeSelector, r.NodeSelector) ||
		len(s.SchedulingGates)+len(s.ReadinessGates)+len(s.InitContainers)+len(s.EphemeralContainers) != 0 ||
		!dnsLabel.MatchString(r.Hostname) || s.SetHostnameAsFQDN || s.Hostname != "" && s.Hostname != r.Hostname ||
		s.HostNetwork || s.HostIPC || s.HostPID || s.ShareProcessNamespace || s.AutomountServiceAccountToken == nil || *s.AutomountServiceAccountToken {
		return nil, errors.New("controller or replacement template mismatch")
	}
	// Narrow the original selector. Never replace a hostname requirement
	// owned by the application, even if it happens to match this worker.
	const hostname = "kubernetes.io/hostname"
	if _, exists := s.NodeSelector[hostname]; exists {
		return nil, errors.New("pre-existing hostname selector")
	}
	placement := map[string]string{hostname: r.Node}
	maps.Copy(placement, s.NodeSelector)
	operations := []map[string]any{
		{"op": "add", "path": "/spec/schedulingGates", "value": []map[string]string{{"name": "cmotion.blueteam.au/staged"}}},
		{"op": "add", "path": "/spec/runtimeClassName", "value": "cmotion"},
		{"op": "add", "path": "/spec/nodeSelector", "value": placement},
		{"op": "add", "path": "/spec/readinessGates", "value": []map[string]string{{"conditionType": "cmotion.blueteam.au/Verified"}}},
		{"op": "add", "path": "/spec/hostname", "value": r.Hostname},
	}
	if r.Revision == "" || r.Slot != "" && r.Slot != "0" && r.Slot != "1" {
		return nil, errors.New("missing revision or unsupported replica")
	}
	if _, exists := m.Labels["slot"]; exists {
		return nil, errors.New("ambiguous lab replica selection")
	}
	if r.Owner.Kind == "ReplicaSet" {
		if m.Labels["pod-template-hash"] != r.Revision {
			return nil, errors.New("unreserved ReplicaSet revision")
		}
		if r.Slot != "" {
			operations = append(operations, map[string]any{"op": "add", "path": "/metadata/labels/slot", "value": r.Slot})
		}
	} else {
		// A server-side preview cannot reuse the name of the running Pod.
		// Only a dry run may use the preview name. The controller must
		// supply the exact original ordinal, labels and template revision.
		name := r.Owner.Name + "-" + r.Slot
		if r.Slot == "" || r.Owner.Name != r.App || r.Hostname != name ||
			m.Name != name && !(q.DryRun && m.Name == r.App+"-probe") ||
			m.Labels["controller-revision-hash"] != r.Revision ||
			m.Labels["statefulset.kubernetes.io/pod-name"] != name || m.Labels["apps.kubernetes.io/pod-index"] != r.Slot {
			return nil, errors.New("unreserved StatefulSet revision or ordinal")
		}
	}
	if m.Annotations == nil {
		operations = append(operations, map[string]any{"op": "add", "path": "/metadata/annotations", "value": map[string]string{admission.Annotation: marker}})
	} else {
		operations = append(operations, map[string]any{"op": "add", "path": "/metadata/annotations/cmotion.blueteam.au~1admission", "value": marker})
	}
	return json.Marshal(operations)
}

func admit(w http.ResponseWriter, r *http.Request) {
	var review struct {
		APIVersion, Kind string
		Request          request
	}
	if r.Method != "POST" || json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&review) != nil ||
		review.APIVersion != "admission.k8s.io/v1" || review.Kind != "AdmissionReview" || review.Request.UID == "" {
		http.Error(w, "invalid AdmissionReview", http.StatusBadRequest)
		return
	}
	q := review.Request
	resp := map[string]any{"uid": q.UID, "allowed": false}
	var t reservation
	if raw, err := os.ReadFile(config); err == nil && json.Unmarshal(raw, &t) == nil {
		if data, err := t.patch(q); err == nil {
			resp["allowed"], resp["patchType"], resp["patch"] = true, "JSONPatch", data
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": review.APIVersion, "kind": review.Kind, "response": resp})
}

// The test harness trusts only this run's ephemeral certificate. The private
// key stays in memory and is discarded with the test control plane.
func serverCert() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	t := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(3 * time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	if err = os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}
func main() {
	pair, err := serverCert()
	if err != nil {
		log.Fatal(err)
	}
	s := http.Server{Addr: "127.0.0.1:10443", Handler: http.HandlerFunc(admit), ReadTimeout: 4 * time.Second, WriteTimeout: 4 * time.Second, IdleTimeout: 15 * time.Second,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}}}
	log.Fatal(s.ListenAndServeTLS("", ""))
}
