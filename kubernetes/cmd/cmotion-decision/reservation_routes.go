package main

import (
	"encoding/json"
	"io"
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// During restartable Pod retirement the original selector stays intact.
// Each receipt names the expected sole Ready endpoint or records vacancy.
type reservationRoutes struct {
	Waiting                        *cristatus.WaitingSandbox `json:",omitempty"`
	Source, Vacant, Gated, Serving *plan.RouteObservation    `json:",omitempty"`
}

func (s state) validReservationRoutes() bool {
	v := s.ReservationRoutes
	if v == nil {
		return true
	}
	if !s.guardedRetirement() || s.SourceRoutes == nil || len(s.SourceRoutes.Services) != 1 ||
		s.SourceRoutes.AdditionalServices != 0 || s.sourceBinding() == nil {
		return false
	}
	switch s.Phase {
	case "Preparing", "Copying", "Reserved":
		return *v == (reservationRoutes{})
	}
	w := v.Waiting
	a := s.SourceRuntime.CRI.Identity
	if w == nil || !w.Valid() || s.WaitingPod == nil || w.Scope != *s.WaitingPod ||
		w.Namespace != a.Namespace || w.Name != s.Candidate.Name || w.IP == a.IP || s.LiveTemplate == nil {
		return false
	}
	if s.StartedPod != nil && (s.DestinationRuntime.CRI.IP != w.IP || s.Destination.IP != w.IP ||
		s.DestinationRuntime.CRI.Name != w.Name || s.DestinationRuntime.CRI.Handler != w.Handler) {
		return false
	}
	r := s.SourceRoutes.Services[0]
	matches := func(obs *plan.RouteObservation, needed bool, stage, ready string) bool {
		if !needed {
			return obs == nil
		}
		return obs != nil && *obs == (plan.RouteObservation{Stage: stage, Service: r.Service,
			Configuration: r.Configuration, DestinationUID: w.Scope.UID, ReadyUID: ready, SelectorTerms: s.LiveTemplate.SelectorTerms})
	}
	live := s.Phase == "Activated" || s.Phase == "Committed"
	return matches(v.Source, s.Phase != "SandboxReady", plan.BeforeEviction, a.UID) &&
		matches(v.Vacant, s.SourceRetired, plan.AfterRetirement, "") &&
		matches(v.Gated, live || s.Phase == "Publishing", plan.BeforeReadiness, "") &&
		matches(v.Serving, live, plan.AfterReadiness, w.Scope.UID)
}

func (s state) keepsReservationRoutes(n state) bool {
	a, b := s.ReservationRoutes, n.ReservationRoutes
	if a == nil || b == nil {
		return a == b
	}
	return n.validReservationRoutes() && (a.Waiting == nil || reflect.DeepEqual(a.Waiting, b.Waiting)) &&
		(a.Source == nil || reflect.DeepEqual(a.Source, b.Source)) &&
		(a.Vacant == nil || reflect.DeepEqual(a.Vacant, b.Vacant)) &&
		(a.Gated == nil || reflect.DeepEqual(a.Gated, b.Gated)) &&
		(a.Serving == nil || reflect.DeepEqual(a.Serving, b.Serving))
}

func (s state) auditReservation(stage string, raw json.RawMessage, stopped *cristatus.PodScope, out io.Writer) error {
	v := s.ReservationRoutes
	if v == nil || v.Waiting == nil || !s.validPodScope() || !s.validReservationRoutes() ||
		(stopped != nil) != (stage == plan.AfterRetirement) {
		return errServiceAudit
	}
	h := s.handoff()
	switch stage {
	case plan.BeforeEviction:
		if s.Phase != "SandboxReady" && s.Phase != "Frozen" || s.SourceRetired || s.PodEvicted {
			return errServiceAudit
		}
	case plan.AfterRetirement:
		if s.Phase != "Evicted" && s.Phase != "Restoring" || !s.PodEvicted || s.ActivePod == nil ||
			!stopped.RetiredFrom(*s.ActivePod, s.SourceRuntime.CRI.Identity) {
			return errServiceAudit
		}
	case plan.BeforeReadiness, plan.AfterReadiness:
		if s.Phase != "Publishing" && !(stage == plan.BeforeReadiness && s.Phase == "Commit") ||
			!s.VerificationGated || !s.SourceRetired || s.Before != s.After || !s.residentMatches(s.After) ||
			!s.taskCRI(s.Destination, s.DestinationRuntime, true) || s.Destination.Node != s.Target || s.Destination.Name != s.Candidate.Name {
			return errServiceAudit
		}
	default:
		return errServiceAudit
	}
	if stage == plan.BeforeEviction || stage == plan.AfterRetirement {
		h.Destination.Node, h.Destination.QoS = s.Target, s.Source.QoS
	}
	observed, err := h.InspectReservation(stage, *v.Waiting, raw)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(observed)
}
