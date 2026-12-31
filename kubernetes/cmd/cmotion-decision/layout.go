package main

// An extra execution check for imported single-process workloads. Its
// lifetime is the original execution, independent of Pod, worker and PID.
// The application identity, counter and resident bytes are still required.
type executionComparison struct {
	ProcessLayout, ApplicationContinuity string
	SourceLocalPV, TargetLocalPV         string `json:",omitempty"`
}

type executionLayout struct {
	LayoutAudited    bool                 `json:",omitempty"`
	LayoutComparison *executionComparison `json:",omitempty"`
	FrozenLayout     string               `json:",omitempty"`
	StoppedLayout    *stoppedLayout       `json:",omitempty"`
}

type stoppedLayout struct{ SourceUID, UID, ID, Digest string }

func (s state) validLayout() bool {
	if s.Group != nil && (s.Group.SourceRuntime.Layout != "" || s.Group.DestinationRuntime.Layout != "") {
		return false
	}
	want := s.Origin.Layout
	if want == "" {
		return s.executionLayout == (executionLayout{}) && s.SourceRuntime.Layout == "" && s.DestinationRuntime.Layout == ""
	}
	if !s.LayoutAudited || !txID.MatchString(want) || s.SourceRuntime.Layout != want || !s.validOrigin() ||
		s.RuntimeFirst || s.DirectTCP || s.SourceRuntime.Tree.Count != 0 || !s.DirectCRI {
		return false
	}
	frozen, restored := true, false
	switch s.Phase {
	case "Preparing", "Copying", "Prepared", "Holding", "Freezing":
		frozen = false
	case "Reserved", "SandboxReady":
		frozen = s.lateSandbox()
	case "RevokingLocal", "LocalRevoked", "RelocatingPV", "ActivatingLocal":
		if s.Storage != "local" || s.Origin.Local == (importedLocal{}) {
			return false
		}
	case "ReleasedStorage":
		if s.Origin.Local == (importedLocal{}) && s.Origin.Single == (importedController{}) {
			return false
		}
	case "AwaitingDetach", "Detached", "AllowingAttach":
		if s.Origin.Single.Disk == (importedDisk{}) || s.Storage != "csi" {
			return false
		}
	case "ReleasingStorage", "StorageStopped", "StartingStorage":
		if s.Origin.Single == (importedController{}) || s.Storage != "nfs" {
			return false
		}
	case "Paused", "Frozen", "Evicting", "Evicted", "EvictionDenied", "RollingBack", "RolledBack", "Restoring":
	case "Commit", "Publishing", "Switching", "Resuming", "Activated", "Committed":
		restored = true
	default:
		return false
	}
	if frozen && s.FrozenLayout != want || !frozen && s.FrozenLayout != "" {
		return false
	}
	if !restored {
		return s.LayoutComparison == nil && s.StoppedLayout == nil && s.DestinationRuntime.Layout == ""
	}
	d := s.Destination
	expected := executionComparison{ProcessLayout: "match", ApplicationContinuity: "unverified"}
	if s.Origin.Local != (importedLocal{}) && !s.Origin.Local.RetainClaim {
		expected.SourceLocalPV, expected.TargetLocalPV = "cmotion-"+s.Source.Node, "cmotion-"+s.Target
	}
	return s.LayoutComparison != nil && *s.LayoutComparison == expected &&
		s.StoppedLayout != nil && d.UID != "" && d.UID != s.Source.UID && d.ID != s.Source.ID &&
		txID.MatchString(d.ID) && d.UID == s.Candidate.UID && d.ID == s.Candidate.ID &&
		*s.StoppedLayout == (stoppedLayout{s.Source.UID, d.UID, d.ID, want}) && s.DestinationRuntime.Layout == want
}
