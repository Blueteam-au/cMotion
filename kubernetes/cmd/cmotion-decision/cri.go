package main

import "github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"

// The driver must opt in before any state-changing operation. Pin all
// identity fields across ownership changes, excluding resource samples.
// CRI names the namespace. The separate journal field s.Namespace is its UID.
func (s state) taskCRI(t task, p process, target bool) bool {
	r := p.CRI
	if !s.DirectCRI {
		return r == (cristatus.Receipt{})
	}
	return r.Valid() && r.Attempt == 0 && r.SandboxAttempt == 0 && r.UID == t.UID && r.ID == t.ID &&
		r.Name == t.Name && r.Namespace == "motion-runtime" && r.Container == t.Container && r.Image == t.Image && r.IP == t.IP &&
		r.PID == p.PID && r.Sandbox == p.Sandbox && (r.Handler == "cmotion" || !target && (r.Handler == "" || r.Handler == "runc"))
}

func (s state) initialCRI() bool {
	if !s.taskCRI(s.Source, s.SourceRuntime, false) || s.DestinationRuntime.CRI != (cristatus.Receipt{}) {
		return false
	}
	g := s.Group
	return g == nil || s.taskCRI(g.Source, g.SourceRuntime, false) && g.DestinationRuntime.CRI == (cristatus.Receipt{}) &&
		g.SourceRuntime.CRI.Handler == s.SourceRuntime.CRI.Handler && g.SourceRuntime.CRI.RuntimeVersion == s.SourceRuntime.CRI.RuntimeVersion
}

func (s state) checkCRI(n state) bool {
	if s.DirectCRI != n.DirectCRI || s.SourceRuntime.CRI != n.SourceRuntime.CRI || s.DirectCRI && s.SourceRuntime != n.SourceRuntime || (s.Group == nil) != (n.Group == nil) {
		return false
	}
	valid := func(t task, src, old, next process) bool {
		if n.Phase != "Commit" {
			return old.CRI == next.CRI && (!n.DirectCRI || old == next)
		}
		return old.CRI == (cristatus.Receipt{}) && n.taskCRI(t, next, true) && (!n.DirectCRI ||
			src.CRI.Sandbox != next.CRI.Sandbox && src.CRI.RuntimeVersion == next.CRI.RuntimeVersion)
	}
	if !valid(n.Destination, n.SourceRuntime, s.DestinationRuntime, n.DestinationRuntime) {
		return false
	}
	a, b := s.Group, n.Group
	return b == nil || a.SourceRuntime.CRI == b.SourceRuntime.CRI && valid(b.Destination, b.SourceRuntime, a.DestinationRuntime, b.DestinationRuntime)
}
