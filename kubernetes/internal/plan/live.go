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
	if len(raw) > 2<<20 || json.Unmarshal(raw, &p) != nil || a.Result != "match" || a.Reservation != nil ||
		a.Comparison == nil || !a.Comparison.Matches() || a.Source != ref("Pod", p.Metadata) ||
		p.Spec.RestartPolicy != a.RestartPolicy || !p.runningContainer(r, qos) {
		return false
	}
	effective := p.Spec.Hostname
	if effective == "" {
		effective = p.Metadata.Name
	}
	if hostname != effective {
		return false
	}
	ready, containers := false, false
	for _, c := range p.Status.Conditions {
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
	return ready && containers
}

func (p *pod) runningContainer(r cristatus.Identity, qos string) bool {
	if !r.Valid() || r.Attempt != 0 || r.SandboxAttempt != 0 ||
		p.Metadata.ResourceVersion == "" || p.Metadata.DeletionTimestamp != "" ||
		r.Name != p.Metadata.Name || r.Namespace != p.Metadata.Namespace || r.UID != p.Metadata.UID ||
		p.Spec.RuntimeClassName != r.Handler || len(p.Spec.Containers) != 1 ||
		p.Spec.Containers[0].Name != r.Container || p.Spec.Containers[0].Image != r.Image ||
		len(p.Spec.InitContainers) != 0 || len(p.Spec.EphemeralContainers) != 0 {
		return false
	}
	s := p.Status
	if s.Phase != "Running" || s.QoSClass != qos || s.PodIP != r.IP || len(s.PodIPs) != 1 ||
		s.PodIPs[0].IP != r.IP || len(s.ContainerStatuses) != 1 || len(s.InitContainerStatuses) != 0 {
		return false
	}
	t := s.ContainerStatuses[0]
	if t.RestartCount != 0 || !t.Ready || t.Name != r.Container ||
		t.ImageID != r.Image || t.ContainerID != "containerd://"+r.ID || t.State.Running == nil {
		return false
	}
	// metav1.Time in the Kubernetes API can omit fractional seconds.
	at, err := time.Parse(time.RFC3339Nano, t.State.Running.StartedAt)
	return err == nil && at.Unix() == time.Unix(0, r.StartedAt).Unix()
}
