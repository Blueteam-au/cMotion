package main

import (
	"encoding/json"
	"maps"
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

type reservation struct{ UID, Node, Name string }
type localBinding struct{ PV, Claim string }

// The active directory can be renamed only after the original Pod has
// gone. The replacement must remain gated throughout both local operations.
type localJournal struct {
	PVSourceGone                              string                `json:",omitempty"`
	PVPreview, PVInspected, PVMoved           *localproof.Placement `json:",omitempty"`
	Pending                                   *reservation          `json:",omitempty"`
	LocalRoot                                 string                `json:",omitempty"`
	LocalBefore, LocalRevoked, LocalActivated *localproof.Pair      `json:",omitempty"`
	RetireInspection, PublishInspection       *localproof.Pair      `json:",omitempty"`
}

func (s state) localBindings() map[string]localBinding {
	if s.Storage != "local" {
		return nil
	}
	var refs map[string]localBinding
	if json.Unmarshal(s.Binding, &refs) != nil || len(refs) != 2 {
		return nil
	}
	a, b := refs[s.Source.Node], refs[s.Target]
	if a.PV == "" || a.Claim == "" || b.PV == "" || b.Claim == "" || (a.PV == b.PV) != s.Origin.Local.RetainClaim || (a.Claim == b.Claim) != s.Origin.Local.RetainClaim {
		return nil
	}
	return refs
}

func (s state) initialLocal() bool {
	if len(s.DiskCopies) != 0 || s.localJournal != (localJournal{LocalRoot: s.LocalRoot}) {
		return false
	}
	if s.Storage != "local" {
		return s.LocalRoot == ""
	}
	return s.localBindings() != nil && txID.MatchString(s.LocalRoot)
}

func (s state) localCandidate() bool {
	p := s.Pending
	return p != nil && p.UID != "" && p.UID != s.Source.UID && p.Name != "" && p.Name != s.Source.Name && p.Node == s.Target
}

func (s state) localBaseline() bool {
	if s.Storage != "local" || s.Kind != "Pod" || s.Source.Node == s.Target || s.localBindings() == nil ||
		!s.localCandidate() || len(s.Rounds) != 3 || len(s.DiskCopies) != 3 ||
		s.LocalBefore == nil || s.LocalRoot != s.LocalBefore.Source.Identity || !s.LocalBefore.Initial(s.DiskCopies[2].digest) {
		return false
	}
	for i, name := range []string{"initial", "delta", "final"} {
		if s.Rounds[i].Layer != name || !s.localReceipt(i) {
			return false
		}
	}
	return true
}

// On restart the state says which rename was permitted, not whether it
// completed. The controller must re-read both workers and the gated Pod.
func (s state) inspectLocal() bool {
	if !s.localBaseline() || !s.validAffinity() || !s.SourceRetired || s.StorageFenced || s.RouteVerified || s.VerificationGated ||
		s.Candidate.UID != "" || s.Candidate.ID != "" || s.Destination != (task{}) || s.LocalActivated != nil || s.PublishInspection != nil {
		return false
	}
	switch s.Phase {
	case "RevokingLocal":
		return s.LocalRevoked == nil && s.RetireInspection == nil
	case "LocalRevoked", "RelocatingPV", "ActivatingLocal":
		if s.RetireInspection != nil && *s.RetireInspection != *s.LocalBefore && *s.RetireInspection != s.LocalBefore.At("retired", "final") {
			return false
		}
		return s.LocalRevoked != nil && *s.LocalRevoked == s.LocalBefore.At("retired", "final")
	}
	return false
}

func (s state) checkLocal(n state) bool {
	if s.Storage != "local" {
		return n.localJournal == (localJournal{}) && len(n.DiskCopies) == 0
	}
	if next := n.localBindings(); n.LocalRoot != s.LocalRoot || next == nil || !maps.Equal(next, s.localBindings()) {
		return false
	}
	want := s.localJournal
	switch n.Phase {
	case "Prepared":
		if !n.localCandidate() {
			return false
		}
		want.Pending, want.PVPreview = n.Pending, n.PVPreview
	case "Frozen":
		if !n.localBaseline() {
			return false
		}
		want.LocalBefore = n.LocalBefore
	case "RevokingLocal", "RelocatingPV", "ActivatingLocal":
		if n.Phase == "RevokingLocal" && s.Origin.Local.RetainClaim {
			want.PVSourceGone = n.PVSourceGone
		}
		if n.Phase == "ActivatingLocal" && s.Origin.Local.RetainClaim {
			if s.Phase != "RelocatingPV" || !s.inspectLocal() {
				return false
			}
			want.PVInspected, want.PVMoved = n.PVInspected, n.PVMoved
		}
		if !n.inspectLocal() {
			return false
		}
	case "LocalRevoked":
		if !s.inspectLocal() || n.LocalRevoked == nil || *n.LocalRevoked != s.LocalBefore.At("retired", "final") {
			return false
		}
		if got := n.RetireInspection; got != nil && *got != *s.LocalBefore && *got != *n.LocalRevoked {
			return false
		}
		want.LocalRevoked, want.RetireInspection = n.LocalRevoked, n.RetireInspection
	case "ReleasedStorage":
		if !s.inspectLocal() || !n.StorageFenced || n.LocalActivated == nil || *n.LocalActivated != s.LocalBefore.At("retired", "active") {
			return false
		}
		if got := n.PublishInspection; got != nil && *got != *s.LocalRevoked && *got != *n.LocalActivated {
			return false
		}
		want.LocalActivated, want.PublishInspection = n.LocalActivated, n.PublishInspection
	case "Reserved":
		if n.LocalActivated == nil || !n.localCandidate() || n.Candidate.UID != n.Pending.UID || n.Candidate.Name != n.Pending.Name {
			return false
		}
	}
	return reflect.DeepEqual(want, n.localJournal)
}
