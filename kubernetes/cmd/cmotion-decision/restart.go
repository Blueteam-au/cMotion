package main

import (
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// A replacement can wait behind the runtime gate while the source runs.
// When the source can restart, no restore permit may be released until
// its UID is retired from Kubernetes, containerd and the cgroup tree.
type podRetirement struct {
	WitnessEviction       bool                `json:",omitempty"`
	EvictionReceipt       *evictionReceipt    `json:",omitempty"`
	ActivePod, RetiredPod *cristatus.PodScope `json:",omitempty"`
	PodEviction           *plan.Identity      `json:",omitempty"`
	PodEvicted            bool                `json:",omitempty"`
}

func (s state) restartPolicy() string {
	if s.PodPreview != nil {
		return s.PodPreview.RestartPolicy
	}
	return ""
}

func (s state) restartable() bool {
	policy := s.restartPolicy()
	return policy == "Always" || policy == "OnFailure"
}

func (s state) validPodScope() bool {
	if !s.restartable() {
		return (s.restartPolicy() == "" || s.restartPolicy() == "Never") && s.podRetirement == (podRetirement{})
	}
	if s.ActivePod == nil || !s.ActivePod.ActiveFor(s.SourceRuntime.CRI.Identity) ||
		!s.taskCRI(s.Source, s.SourceRuntime, false) || !s.validReservation() ||
		s.Kind != "Pod" || s.SubjectUID != s.Source.UID || s.Storage != "none" || s.SupervisedRelay ||
		s.Group != nil || s.DirectTCP || s.OriginalPolicy != nil || s.OriginalConfig != nil ||
		s.RuntimeFirst || s.DirtyPages || s.StorageFenced || s.ServiceIsolation ||
		!(s.Source.Container == "catalog" && s.Origin != (origin{}) || s.Source.Container == "memcached" || s.guardedRetirement()) {
		return false
	}
	requested, accepted, retired := false, false, false
	switch s.Phase {
	case "Restoring", "Commit", "Publishing", "Activated", "Committed":
		retired = true
		fallthrough
	case "Evicted":
		accepted = true
		fallthrough
	case "Evicting", "EvictionDenied":
		requested = true
	case "RollingBack", "RolledBack":
		// Either a pre-eviction failure or an explicit policy refusal.
		requested = s.PodEviction != nil
	}
	if requested != (s.PodEviction != nil) || accepted != s.PodEvicted ||
		retired != s.SourceRetired || retired != (s.RetiredPod != nil) {
		return false
	}
	if requested && (*s.PodEviction != s.PodPreview.Source || !txID.MatchString(s.Candidate.ID) ||
		s.Candidate.ID == s.Source.ID || len(s.Rounds) != 3 || s.Rounds[2].Layer != "final" ||
		!txID.MatchString(s.Rounds[2].Digest) || s.Held.Count < 1 || s.Held.Count != s.Before.Count ||
		s.Held.Chain != s.Before.Chain || !token.MatchString(s.Before.Chain) || !token.MatchString(s.Before.RunID) ||
		!s.residentMatches(s.Before)) {
		return false
	}
	return s.hasEvictionEvidence() && (!retired || s.RetiredPod.RetiredFrom(*s.ActivePod, s.SourceRuntime.CRI.Identity))
}

func (s state) keepsPodScope(n state) bool {
	return n.validPodScope() && s.WitnessEviction == n.WitnessEviction &&
		(n.Phase == "Evicted" || reflect.DeepEqual(s.EvictionReceipt, n.EvictionReceipt)) &&
		reflect.DeepEqual(s.ActivePod, n.ActivePod) &&
		(n.Phase == "Evicting" || reflect.DeepEqual(s.PodEviction, n.PodEviction)) &&
		(n.Phase == "Evicted" || n.PodEvicted == s.PodEvicted) &&
		(n.Phase == "Restoring" || reflect.DeepEqual(s.RetiredPod, n.RetiredPod))
}
