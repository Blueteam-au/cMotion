package main

import (
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

// A timing experiment for the lab's evicted, single-process, memory-only
// Redis replicas. This ledger does not call StopContainer or delete a Pod.
// A successful stop is never a substitute for observing source retirement.
type retirement struct {
	UID, ID, Method     string
	UntilGoneMS, StopMS float64
}

func (s state) retirementProfile() bool {
	return (s.RetirementMode == "cri" || s.RetirementMode == "kubelet") && s.Origin.ControllerUID != "" &&
		s.validOrigin() && s.OriginalConfig != nil && s.SourceRuntime.Tree == (tasktree.Receipt{}) &&
		!s.SourceRuntime.SystemdCgroup && s.Source.Container == "redis" && s.taskCRI(s.Source, s.SourceRuntime, false)
}

func (s state) initialRetirement() bool {
	return s.Retirement == nil && s.ToEvictedMS == 0 && (s.RetirementMode == "" || s.retirementProfile())
}

func (s state) checkRetirement(n state) bool {
	if s.RetirementMode != n.RetirementMode {
		return false
	}
	if s.RetirementMode == "" {
		return n.initialRetirement()
	}
	if !n.retirementProfile() || (n.Retirement != nil) != n.SourceRetired {
		return false
	}
	if n.Phase == "Evicted" {
		return s.ToEvictedMS == 0 && n.ToEvictedMS > 0 && n.ToEvictedMS <= n.DurationMs && n.Retirement == nil &&
			len(n.Rounds) == 3 && n.Rounds[2].Layer == "final" && n.residentMatches(n.Before)
	}
	if s.ToEvictedMS != n.ToEvictedMS {
		return false
	}
	if s.Phase != "Evicted" {
		return s.Retirement == nil && n.Retirement == nil || s.Retirement != nil && n.Retirement != nil && *s.Retirement == *n.Retirement
	}
	r := n.Retirement
	return n.Phase == "Reserved" && r != nil && r.UID == s.Source.UID && r.ID == s.Source.ID && s.ToEvictedMS > 0 &&
		r.UntilGoneMS > s.ToEvictedMS && r.UntilGoneMS <= n.DurationMs && slices.Contains([]string{s.RetirementMode, "recovery"}, r.Method) &&
		(r.Method == "cri" && r.StopMS > 0 && r.StopMS <= r.UntilGoneMS-s.ToEvictedMS || r.Method != "cri" && r.StopMS == 0)
}
