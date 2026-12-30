package plan

import (
	"fmt"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

// NodeRuntime contains counts only. Match every running application or
// retained DaemonSet with the live API. Inactive metadata cannot serve as
// proof of life or permit an otherwise empty inventory to clear.
type NodeRuntime struct {
	ObservedAtMS int64 `json:"observedAtMs"`
	MatchedPods  int   `json:"matchedPods"`
	Retained     int   `json:"retainedDaemonSets"`
	Ready        int   `json:"readySandboxes"`
	Stopped      int   `json:"notReadySandboxes"`
	Running      int   `json:"runningContainers"`
	Exited       int   `json:"exitedContainers"`
	Unsettled    int   `json:"createdOrUnknownContainers"`
	Unmatched    int   `json:"unmatchedObservations"`
	Conflicts    int   `json:"conflictingPods"`
	NoResidual   bool  `json:"noResidualRuntime"`
}

// Accounted is also used at each durable evacuation cursor. It does not
// establish process continuity or authorize retirement of a specific UID.
func (r NodeRuntime) Accounted(remaining, retained int, now time.Time) bool {
	return r.ObservedAtMS >= now.Add(-30*time.Second).UnixMilli() && r.ObservedAtMS <= now.Add(5*time.Second).UnixMilli() &&
		r.reconciled(remaining, retained) && r.NoResidual == (remaining == 0 && r.Stopped == 0 && r.Exited == 0)
}

func (r NodeRuntime) reconciled(remaining, retained int) bool {
	return r.Ready == r.MatchedPods && r.MatchedPods == remaining+retained && r.Retained == retained &&
		r.Unmatched == 0 && r.Conflicts == 0 && r.Unsettled == 0 && r.Running >= r.Ready &&
		(r.Ready != 0 || r.Running == 0) && r.Stopped >= 0 && r.Exited >= 0
}

type runtimeIndex struct {
	boxes   map[string]string
	running map[string]cristatus.ContainerRef
}

// Only the current attempt in a ready sandbox can satisfy an API member.
// A terminated normal init container is not a current task. An Always
// restartable init container must match exactly like a regular container.
func (x runtimeIndex) consumes(p pod) bool {
	m := p.Metadata
	key := cristatus.PodKey(m.UID, m.Namespace, m.Name)
	box := x.boxes[key]
	if key == "" || box == "" || p.Status.Phase != "Running" || m.DeletionTimestamp != "" ||
		len(p.Spec.EphemeralContainers) != 0 || len(p.Spec.Containers) == 0 {
		return false
	}
	delete(x.boxes, key)
	type role struct{ init, active bool }
	wanted := map[string]role{}
	for _, c := range p.Spec.Containers {
		if _, dup := wanted[c.Name]; dup {
			return false
		}
		wanted[c.Name] = role{active: true}
	}
	for _, c := range p.Spec.InitContainers {
		if _, dup := wanted[c.Name]; dup {
			return false
		}
		wanted[c.Name] = role{init: true, active: c.RestartPolicy == "Always"}
	}
	seen := map[string]bool{}
	check := func(status []containerStatus, init bool) bool {
		for _, s := range status {
			want, ok := wanted[s.Name]
			if !ok || seen[s.Name] || want.init != init || want.active != (s.State.Running != nil) {
				return false
			}
			seen[s.Name] = true
			if !want.active {
				continue
			}
			id, ok := strings.CutPrefix(s.ContainerID, "containerd://")
			ref := cristatus.RuntimeKey(id)
			task, present := x.running[ref]
			if !ok || !present || task.Pod != key || task.Container != cristatus.ContainerKey(s.Name) ||
				task.Sandbox != box || int64(s.RestartCount) != int64(task.Attempt) {
				return false
			}
			delete(x.running, ref)
		}
		return true
	}
	return check(p.Status.ContainerStatuses, false) && check(p.Status.InitContainerStatuses, true) && len(seen) == len(wanted)
}

func (i inventory) auditNodeRuntime(name string, selected []pod, e *Evacuation) error {
	sample := i.NodeRuntime
	n := i.nodes[name]
	host := n.Status.NodeInfo
	now := time.Now()
	if !e.WholeNode || host.OperatingSystem != "linux" || !sample.Matches(name, n.Metadata.UID, host.BootID, host.ContainerRuntimeVersion, now) {
		return fmt.Errorf("source runtime evidence is stale or belongs to a different worker, boot or runtime")
	}
	r := &NodeRuntime{ObservedAtMS: sample.ObservedAtMS, Retained: len(e.Retained)}
	x := runtimeIndex{map[string]string{}, map[string]cristatus.ContainerRef{}}
	for _, box := range sample.Sandboxes {
		if !box.Ready {
			r.Stopped++
			continue
		}
		r.Ready++
		if x.boxes[box.Pod] != "" {
			r.Unmatched++
			continue
		}
		x.boxes[box.Pod] = box.ID
	}
	for _, task := range sample.Containers {
		switch task.State {
		case "exited":
			r.Exited++
		case "running":
			r.Running++
			x.running[task.ID] = task
		default:
			r.Unsettled++
		}
	}
	terminal := make(map[string]bool, len(e.Terminal))
	for _, p := range e.Terminal {
		terminal[p.UID] = true
	}
	for _, p := range selected {
		if terminal[p.Metadata.UID] {
			continue
		}
		if !x.consumes(p) {
			r.Conflicts++
			continue
		}
		r.MatchedPods++
	}
	r.Unmatched += len(x.boxes) + len(x.running)
	r.NoResidual = len(e.Remaining) == 0 && r.Stopped == 0 && r.Exited == 0 && r.reconciled(0, len(e.Retained))
	e.Runtime = r
	e.InventoryClear = e.InventoryClear && r.NoResidual
	return nil
}
