package plan

import (
	"encoding/json"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

// RunningSource compares a fresh API read with the exact CRI task used in
// the admission preview. The caller must also pass the raw API result to
// replacement.Build to verify spec, identity, node and resourceVersion.
func (a AdmissionAudit) RunningSource(raw json.RawMessage, r cristatus.Identity, qos, hostname string) bool {
	var p pod
	if !r.Valid() || r.Attempt != 0 || r.SandboxAttempt != 0 || len(raw) > 2<<20 ||
		json.Unmarshal(raw, &p) != nil || a.Result != "match" || a.Reservation != nil ||
		a.Comparison == nil || !a.Comparison.Matches() || a.Source != ref("Pod", p.Metadata) ||
		r.Name != a.Source.Name || r.Namespace != a.Source.Namespace || r.UID != a.Source.UID ||
		p.Spec.RuntimeClassName != r.Handler || len(p.Spec.Containers) != 1 ||
		p.Spec.Containers[0].Name != r.Container || p.Spec.Containers[0].Image != r.Image || p.Spec.RestartPolicy != a.RestartPolicy {
		return false
	}
	effective := p.Spec.Hostname
	if effective == "" {
		effective = p.Metadata.Name
	}
	if hostname != effective {
		return false
	}
	s := p.Status
	if s.Phase != "Running" || s.QoSClass != qos || s.PodIP != r.IP || len(s.PodIPs) != 1 ||
		s.PodIPs[0].IP != r.IP || len(s.ContainerStatuses) != 1 || len(s.InitContainerStatuses) != 0 {
		return false
	}
	ready, containers := false, false
	for _, c := range s.Conditions {
		switch c.Type {
		case "Ready":
			if ready || c.Status != "True" {
				return false
			}
			ready = true
		case "ContainersReady":
			if containers || c.Status != "True" {
				return false
			}
			containers = true
		}
	}
	t := s.ContainerStatuses[0]
	if !ready || !containers || t.RestartCount != 0 || !t.Ready || t.Name != r.Container ||
		t.ImageID != r.Image || t.ContainerID != "containerd://"+r.ID || t.State.Running == nil {
		return false
	}
	// metav1.Time in the Kubernetes API can omit fractional seconds.
	at, err := time.Parse(time.RFC3339Nano, t.State.Running.StartedAt)
	return err == nil && at.Unix() == time.Unix(0, r.StartedAt).Unix()
}
