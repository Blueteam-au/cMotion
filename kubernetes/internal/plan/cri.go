package plan

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

type member struct{ uid, container string }

type runtimeEvidence struct {
	tasks    map[member]cristatus.Receipt
	handlers map[string]string
}

// Only read RuntimeClasses for selected Pods with supplied evidence. A class
// name can differ from its handler. Never infer the latter from the former.
func (i *inventory) prepareEvidence(ctx context.Context, k reader, selected []pod) error {
	if i.CRI == nil && !i.AuditOCI {
		return nil
	}
	if len(i.CRI) == 0 {
		return cristatus.ErrReceipt
	}
	i.AuditOCI = i.AuditOCI || i.CRI[0].OCI.ObservedAtMS != 0
	now := time.Now()
	data := runtimeEvidence{tasks: map[member]cristatus.Receipt{}, handlers: map[string]string{}}
	ids := map[string]bool{}
	observed := map[string]bool{}
	sandboxes := map[string]string{}
	for _, r := range i.CRI {
		key := member{r.UID, r.Container}
		if !r.Valid() || data.tasks[key].ID != "" || ids[r.ID] || ids[r.Sandbox] || sandboxes[r.ID] != "" ||
			sandboxes[r.Sandbox] != "" && sandboxes[r.Sandbox] != r.UID {
			return cristatus.ErrReceipt
		}
		ids[r.ID] = true
		observed[r.UID] = true
		sandboxes[r.Sandbox] = r.UID
		if (r.OCI.ObservedAtMS != 0) != i.AuditOCI || i.AuditOCI && !r.OCI.Fresh(now) {
			return errors.New("all requested OCI observations must be complete and fresh")
		}
		data.tasks[key] = r
	}
	for _, p := range selected {
		name := p.Spec.RuntimeClassName
		if name == "" || data.handlers[name] != "" {
			continue
		}
		if !observed[p.Metadata.UID] {
			continue
		}
		var class struct {
			Metadata meta
			Handler  string
		}
		if err := get(ctx, k, "runtimeclasses.node.k8s.io", name, &class); err != nil {
			return err
		}
		if class.Metadata.Name != name || class.Metadata.UID == "" || class.Metadata.DeletionTimestamp != "" || class.Handler == "" {
			return errors.New("missing or changing RuntimeClass identity")
		}
		data.handlers[name] = class.Handler
	}
	i.evidence = data
	return nil
}

// Kubernetes publishes metav1.Time at second precision. The full start
// timestamp remains pinned separately in the experimental ownership ledger.
func (i inventory) matchesContainer(p pod, st containerStatus, r cristatus.Identity) bool {
	if st.State.Running == nil || st.ContainerID != "containerd://"+r.ID || st.ImageID != r.Image ||
		p.Metadata.Namespace != r.Namespace || p.Metadata.Name != r.Name || p.Status.PodIP != r.IP ||
		st.RestartCount != int(r.Attempt) || r.SandboxAttempt != 0 {
		return false
	}
	start, err := time.Parse(time.RFC3339, st.State.Running.StartedAt)
	if err != nil || start.Unix() != r.StartedAt/int64(time.Second) {
		return false
	}
	version := i.nodes[p.Spec.NodeName].Status.NodeInfo.ContainerRuntimeVersion
	if !strings.HasPrefix(version, "containerd://") ||
		strings.TrimPrefix(strings.TrimPrefix(version, "containerd://"), "v") != strings.TrimPrefix(r.RuntimeVersion, "v") {
		return false
	}
	if name := p.Spec.RuntimeClassName; name != "" {
		return r.Handler != "" && r.Handler == i.evidence.handlers[name]
	}
	return r.Handler == "" || r.Handler == "runc"
}

func (i inventory) compareEvidence(p pod, row *PodPlan) {
	if i.CRI == nil {
		return
	}
	var sandbox, handler, nsKey, driver string
	pids := map[int]bool{}
	mixed := false
	for idx := range row.Containers {
		c := &row.Containers[idx]
		if c.Role == "init" {
			continue
		}
		key := member{p.Metadata.UID, c.Name}
		r, ok := i.evidence.tasks[key]
		if !ok {
			c.CRI = "missing"
			row.block("missing CRI evidence for a running container")
			continue
		}
		delete(i.evidence.tasks, key)
		states := p.Status.ContainerStatuses
		if c.Role == "sidecar" {
			states = p.Status.InitContainerStatuses
		}
		matches := 0
		for _, st := range states {
			if st.Name == c.Name && i.matchesContainer(p, st, r.Identity) {
				matches++
			}
		}
		if matches == 1 {
			c.CRI = "match"
		} else {
			c.CRI = "conflict"
			row.block("CRI evidence conflicts with container status, Pod identity or runtime")
		}
		if sandbox != "" && (sandbox != r.Sandbox || handler != r.Handler) || pids[r.PID] {
			mixed = true
		}
		if i.AuditOCI {
			i.compareOCI(p, row, c, r)
			if sandbox != "" && (nsKey != r.OCI.NamespaceKey || driver != r.OCI.CgroupDriver) {
				row.block("OCI containers disagree on shared sandbox namespaces or cgroup driver")
				mixed = true
			}
			nsKey, driver = r.OCI.NamespaceKey, r.OCI.CgroupDriver
		}
		sandbox, handler = r.Sandbox, r.Handler
		pids[r.PID] = true
	}
	if mixed {
		row.block("CRI tasks need distinct processes in the same Pod sandbox")
		for idx := range row.Containers {
			if row.Containers[idx].CRI == "match" {
				row.Containers[idx].CRI = "conflict"
			}
		}
	}
}
