package main

import (
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/restoregate"
)

// A guarded restore is still reversible only until the worker grants it.
// The worker must make that decision exclusively, even on a retry.
type restoreControl struct {
	ReservationRoutes        *reservationRoutes       `json:",omitempty"`
	PendingRestore           *restoregate.Observation `json:",omitempty"`
	LiveService              *serviceHandoff          `json:",omitempty"`
	GuardedRestore           bool                     `json:",omitempty"`
	WaitingPod               *cristatus.PodScope      `json:",omitempty"`
	RestoreDecision          *restoregate.Decision    `json:",omitempty"`
	StartedPod, WithdrawnPod *cristatus.PodScope      `json:",omitempty"`
}

// Only a storage-free, directly observed, live-template HTTP Pod can use
// both the exclusive worker choice and whole-UID retirement. The source
// must be retired before a grant, so a late handoff is incompatible.
func (s state) guardedRetirement() bool {
	return s.GuardedRestore && s.restartPolicy() == "Always" && s.Origin.Template != (templateBinding{}) &&
		s.Origin.HTTP != (httpWitness{}) && s.LiveService == nil && !s.SupervisedRelay
}

func (s state) restoreClaim() restoregate.Claim {
	if s.WaitingPod == nil {
		return restoregate.Claim{}
	}
	return restoregate.Claim{Tx: s.Tx, SourceUID: s.Source.UID, UID: s.Candidate.UID, ID: s.Candidate.ID, Sandbox: s.WaitingPod.Sandbox, Layout: s.Origin.Layout}
}

func (s state) validSeal() bool {
	if !s.guardedRetirement() {
		return s.PendingRestore == nil
	}
	switch s.Phase {
	case "Preparing", "Copying", "Reserved", "SandboxReady", "Prepared", "Holding", "Freezing", "Paused":
		return s.PendingRestore == nil && len(s.Rounds) < 3
	case "RollingBack", "RolledBack":
		// A paused source can roll back before the final transfer.
		if len(s.Rounds) == 2 {
			return s.PendingRestore == nil && s.RestoreDecision == nil
		}
	}
	if len(s.Rounds) != 3 || s.PendingRestore == nil || !s.PendingRestore.Pending(s.restoreClaim(), s.Rounds[2].Digest) ||
		s.Held.Count < 1 || s.Before.Count != s.Held.Count || !token.MatchString(s.Held.Chain) ||
		s.Before.Chain != s.Held.Chain || !s.residentMatches(s.Before) {
		return false
	}
	for i, name := range [...]string{"initial", "delta", "final"} {
		r := s.Rounds[i]
		if r.Layer != name || r.Bytes <= 0 || !txID.MatchString(r.Digest) {
			return false
		}
	}
	return true
}

func (s state) validGuard() bool {
	if !s.GuardedRestore {
		return s.restoreControl == (restoreControl{})
	}
	if s.Kind != "Pod" || s.restartPolicy() != "Never" && !s.guardedRetirement() ||
		!s.validServiceHandoff() || !s.validReservationRoutes() || !s.validSeal() || !s.validReservation() || !s.validOrigin() ||
		!s.DirectCRI || !s.LayoutAudited || s.Origin.Layout == "" || s.RuntimeFirst || s.DirectTCP || s.DirtyPages ||
		s.Group != nil || s.Storage != "none" || s.ServiceIsolation || s.SupervisedRelay && s.LiveService == nil || s.OriginalPolicy != nil ||
		s.OriginalConfig != nil || s.SourceRuntime.Tree.Count != 0 || !s.SourceRuntime.CRI.Identity.Valid() {
		return false
	}

	running := s.Phase == "Commit" || s.Phase == "Publishing" || s.Phase == "Switching" || s.Phase == "Resuming" || s.Phase == "Activated" || s.Phase == "Committed"
	if running != (s.StartedPod != nil) {
		return false
	}
	switch s.Phase {
	case "Preparing", "Copying", "Reserved":
		return s.WaitingPod == nil && s.RestoreDecision == nil && s.WithdrawnPod == nil
	}
	p := s.WaitingPod
	if p == nil || p.Sandbox == s.SourceRuntime.CRI.Sandbox || s.Source.ID == s.Candidate.ID {
		return false
	}
	c := s.restoreClaim()
	if !c.Waiting(*p, s.SourceRuntime.CRI.RuntimeVersion) {
		return false
	}
	switch s.Phase {
	case "Evicting", "Evicted", "EvictionDenied":
		if !s.guardedRetirement() {
			return false
		}
		fallthrough
	case "SandboxReady", "Prepared", "Holding", "Freezing", "Paused", "Frozen", "Restoring":
		return s.RestoreDecision == nil && s.WithdrawnPod == nil
	case "RollingBack", "RolledBack":
		// Paused or Frozen may still take the original rollback path
		// before any restore permit. keepsGuard checks the predecessor.
		if s.RestoreDecision == nil {
			return s.WithdrawnPod == nil && s.PendingRestore == nil
		}
	case "Commit", "Publishing", "Switching", "Resuming", "Activated", "Committed":
	default:
		return false
	}
	d := s.RestoreDecision
	if d == nil || len(s.Rounds) != 3 || s.Rounds[2].Layer != "final" || !d.Matches(c, s.Rounds[2].Digest) {
		return false
	}
	if s.Phase == "RollingBack" || s.Phase == "RolledBack" {
		if s.Phase == "RollingBack" && (s.RouteVerified || s.After != (witness{}) || s.Resumed != (progress{})) {
			return false
		}
		retired := *p
		retired.State = "retired"
		return d.Action == restoregate.Withdraw && !s.PodEvicted && s.WithdrawnPod != nil && *s.WithdrawnPod == retired &&
			!s.SourceRetired && !s.VerificationGated && s.Destination == (task{}) && s.DestinationRuntime == (process{}) &&
			s.Before.Count == s.Held.Count && s.Before.Chain == s.Held.Chain && token.MatchString(s.Held.Chain) && s.Held.Count > 0 && s.residentMatches(s.Before)
	}
	active := *p
	active.State = "active"
	return d.Action == restoregate.Grant && s.WithdrawnPod == nil && *s.StartedPod == active &&
		s.StartedPod.ActiveFor(s.DestinationRuntime.CRI.Identity) &&
		s.Destination.UID == p.UID && s.Destination.ID == p.ID
}

func (s state) keepsGuard(n state) bool {
	if n.GuardedRestore != s.GuardedRestore || !n.validGuard() || !s.keepsServiceHandoff(n) || !s.keepsReservationRoutes(n) {
		return false
	}
	if !s.GuardedRestore {
		return true
	}
	if n.Phase != "Frozen" && !reflect.DeepEqual(s.PendingRestore, n.PendingRestore) {
		return false
	}
	if n.Phase != "SandboxReady" && !reflect.DeepEqual(s.WaitingPod, n.WaitingPod) {
		return false
	}
	if n.Phase == "RollingBack" && (s.Phase == "Restoring" || s.PendingRestore != nil) {
		reversible := s.Phase == "Restoring" && !s.restartable() && s.inspectable() ||
			s.guardedRetirement() && (s.Phase == "Frozen" || s.Phase == "EvictionDenied") && s.validSeal() && !s.SourceRetired && !s.PodEvicted
		return reversible && n.RestoreDecision != nil && n.RestoreDecision.Action == restoregate.Withdraw &&
			n.Before == s.Before && n.Held == s.Held && n.After == (witness{}) && n.Resumed == (progress{})
	}
	return (n.Phase == "Commit" || reflect.DeepEqual(s.RestoreDecision, n.RestoreDecision) && reflect.DeepEqual(s.StartedPod, n.StartedPod)) &&
		reflect.DeepEqual(s.WithdrawnPod, n.WithdrawnPod)
}
