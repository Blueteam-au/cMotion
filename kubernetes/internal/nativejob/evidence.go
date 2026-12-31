package nativejob

import (
	"context"
	"errors"
	"maps"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// Scope is recorded in every transaction from observations independent of
// the request. A different Node incarnation cannot inherit the same work.
type Scope struct {
	UID             string `json:"uid"`
	SourceUID       string `json:"sourceUID"`
	DestinationUID  string `json:"destinationUID"`
	RuntimeClassUID string `json:"runtimeClassUID"`
}

type Progress struct {
	AttachmentUID string                `json:"attachmentUID,omitempty"`
	Placement     *localproof.Placement `json:"placement,omitempty"`
	Retained      map[string]string     `json:"retained,omitempty"`
	Status        Status                `json:"status"`
	Confirmed     bool                  `json:"confirmed"`
	Owners        []Owner               `json:"owners,omitempty"`
}

// Private input to the final kubelet comparison, never published in status.
type Owner struct {
	Ref
	Containers    map[string]string `json:"containers"`
	ControllerUID string            `json:"controllerUID,omitempty"`
}

type condition struct{ Type, Status string }

func ready(conditions []condition) bool {
	count := 0
	for _, c := range conditions {
		if c.Type == "Ready" {
			if c.Status != "True" {
				return false
			}
			count++
		}
	}
	return count == 1
}

type containerStatus struct {
	Name, ContainerID string
	Ready             bool
	RestartCount      int
	State             struct{ Running *struct{} }
}

type currentPod struct {
	Metadata struct {
		kube.Metadata
		OwnerReferences []struct {
			Controller bool
			UID        string
		}
	}
	Spec   struct{ NodeName, RuntimeClassName string }
	Status struct {
		Phase                                                                string
		Conditions                                                           []condition
		ContainerStatuses, InitContainerStatuses, EphemeralContainerStatuses []containerStatus
	}
}

func (p currentPod) matches(o Owner, worker string, restored bool) bool {
	if p.Metadata.Deleted != nil || p.Metadata.Namespace != Namespace || p.Metadata.Name != o.Name || p.Metadata.UID != o.UID ||
		p.Spec.NodeName != worker || restored && p.Spec.RuntimeClassName != "cmotion" || p.Status.Phase != "Running" ||
		!ready(p.Status.Conditions) || len(p.Status.EphemeralContainerStatuses) != 0 || len(o.Containers) == 0 ||
		len(p.Status.InitContainerStatuses)+len(p.Status.ContainerStatuses) != len(o.Containers) {
		return false
	}
	controller := ""
	for _, r := range p.Metadata.OwnerReferences {
		if !r.Controller || r.UID == "" || controller != "" {
			return false
		}
		controller = r.UID
	}
	if controller != o.ControllerUID {
		return false
	}
	seen := map[string]bool{}
	for _, group := range [][]containerStatus{p.Status.ContainerStatuses, p.Status.InitContainerStatuses} {
		for _, c := range group {
			cid := o.Containers[c.Name]
			if seen[c.Name] || len(cid) != 64 || !c.Ready || c.State.Running == nil || c.RestartCount != 0 ||
				!strings.HasPrefix(c.ContainerID, "containerd://") || c.ContainerID != "containerd://"+cid {
				return false
			}
			seen[c.Name] = true
		}
	}
	return true
}

var errOwner = errors.New("native ownership, worker or kubelet readiness changed before status publication")

func (j Object) checkWorkers(ctx context.Context, k Client) error {
	s := j.Spec
	ns, rc, err := environment(ctx, k)
	if err != nil || ns != s.NamespaceUID || rc != s.RuntimeClassUID {
		return errOwner
	}
	for _, ref := range []Ref{s.Source, s.Destination} {
		var n struct {
			Metadata kube.Metadata
			Spec     struct{ Unschedulable bool }
			Status   struct{ Conditions []condition }
		}
		if k.Resource(ctx, nil, &n, "get", "node", ref.Name) != nil || n.Metadata.Name != ref.Name || n.Metadata.UID != ref.UID ||
			n.Metadata.Deleted != nil || !ready(n.Status.Conditions) || n.Spec.Unschedulable != (ref == s.Source && s.Action == "Evacuate") {
			return errOwner
		}
	}
	return nil
}

// The private ledger proves continuity. Independently verify that kubelet
// still reports the exact ready tasks, and retired UIDs remain absent.
func (j Object) CheckOwners(ctx context.Context, k Client, p Progress) error {
	if !j.Valid() || !p.Status.Valid(j.Spec) || p.Confirmed || j.checkWorkers(ctx, k) != nil {
		return errOwner
	}
	worker := j.Spec.Destination.Name
	expected := map[string]bool{}
	switch p.Status.Phase {
	case "Committed":
		for _, m := range p.Status.Moves {
			expected[m.DestinationUID] = true
		}
	case "RolledBack":
		if j.Spec.Action != "Move" {
			return errOwner
		}
		worker = j.Spec.Source.Name
		expected[j.Spec.Members[0].UID] = true
	default:
		return errOwner
	}
	var pods struct{ Items []currentPod }
	if len(p.Owners) != len(expected) || k.Resource(ctx, nil, &pods, "get", "pods") != nil {
		return errOwner
	}
	index := map[string]currentPod{}
	for _, pod := range pods.Items {
		uid := pod.Metadata.UID
		if _, old := j.Spec.Member(uid); old && p.Status.Verified {
			return errOwner
		}
		if _, seen := index[uid]; seen || uid == "" {
			return errOwner
		}
		index[uid] = pod
	}
	for _, o := range p.Owners {
		if !expected[o.UID] || !index[o.UID].matches(o, worker, p.Status.Verified) {
			return errOwner
		}
		delete(expected, o.UID)
	}
	if err := j.checkStorage(ctx, k, p); err != nil {
		return err
	}
	if p.Status.Clear {
		s := j.Spec
		r, err := plan.Inspect(ctx, k, plan.Options{Resource: "node/" + s.Source.Name, To: s.Destination.Name,
			AllNamespaces: true, AuditVolumes: true, AuditRoutes: true})
		if err != nil || !s.clear(r, p.Retained) {
			return errOwner
		}
	}
	return nil
}

// The queue's runtime check precedes status publication. Re-read all API
// namespaces and compare the original retained identities as late as possible.
func (s Spec) clear(r plan.Report, retained map[string]string) bool {
	e := r.Evacuation
	if s.Action != "Evacuate" || e == nil || r.Scope != "all namespaces" || !e.WholeNode || !e.Cordoned || !e.InventoryClear ||
		r.Subject.Kind != "Node" || ref(r.Subject) != s.Source || r.Destination.Kind != "Node" || ref(r.Destination) != s.Destination ||
		e.Remaining == nil || len(e.Remaining)+len(e.Terminal) != 0 || len(r.Pods) != len(retained) ||
		e.Routes == nil || !e.Routes.NoSourceReferences || e.Storage == nil || !e.Storage.NoReportedVolumes {
		return false
	}
	found, ok := r.RetainedControllers(s.Source.Name, s.Source.UID)
	return ok && maps.Equal(found, retained)
}
