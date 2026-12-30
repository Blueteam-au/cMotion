package main

import (
	"encoding/json"
	"errors"
	"io"
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// This audit binds the narrowed Service and the retiring Pod to one
// guarded move. The manager applies conditional patches separately.
type serviceHandoff struct {
	Active                           cristatus.PodScope
	Selected, Held, Serving, Retired *plan.RouteObservation
	Stopped                          *cristatus.PodScope
}

func (s state) handoff() plan.Handoff {
	return plan.Handoff{
		Source:      plan.RouteTarget{Identity: s.SourceRuntime.CRI.Identity, Node: s.Source.Node, QoS: s.Source.QoS},
		Destination: plan.RouteTarget{Identity: s.DestinationRuntime.CRI.Identity, Node: s.Destination.Node, QoS: s.Destination.QoS},
		IP:          s.Service.IP, Primary: s.SourceRoutes.Services[0], SelectorTerms: s.LiveTemplate.SelectorTerms,
	}
}

func (s state) validServiceHandoff() bool {
	v := s.LiveService
	if v == nil {
		return true
	}
	if !s.GuardedRestore || s.Origin.Template == (templateBinding{}) || !v.Active.ActiveFor(s.SourceRuntime.CRI.Identity) ||
		s.SourceRoutes == nil || len(s.SourceRoutes.Services) != 1 || s.SourceRoutes.AdditionalServices != 0 {
		return false
	}
	if _, ok := s.binding(s.SourceRoutes, s.Source.UID); !ok {
		return false
	}
	published := s.Phase == "Activated" || s.Phase == "Committed"
	if !published {
		return v.Selected == nil && v.Held == nil && v.Serving == nil && v.Retired == nil && v.Stopped == nil
	}
	if !s.RouteVerified || s.LiveTemplate == nil || v.Selected == nil || v.Held == nil || v.Serving == nil {
		return false
	}
	h := s.handoff()
	original := plan.RouteObservation{Stage: plan.Select, Service: h.Primary.Service, Configuration: h.Primary.Configuration,
		ReadyUID: s.Source.UID, DestinationUID: s.Destination.UID, SelectorTerms: h.SelectorTerms}
	if *v.Selected != original || !txID.MatchString(v.Held.Configuration) || v.Held.Configuration == original.Configuration ||
		v.Held.Service.Version == "" || v.Held.Service.Version == original.Service.Version {
		return false
	}
	held := original
	held.ReadyUID, held.Stage = "", plan.Held
	held.Service.Version, held.Configuration = v.Held.Service.Version, v.Held.Configuration
	serving := held
	serving.ReadyUID, serving.Stage = s.Destination.UID, plan.Serving
	if *v.Held != held || *v.Serving != serving {
		return false
	}
	if s.Phase != "Committed" {
		return v.Retired == nil && v.Stopped == nil && !s.SourceRetired
	}
	serving.Stage = plan.Retired
	return s.SourceRetired && v.Retired != nil && *v.Retired == serving && v.Stopped != nil &&
		v.Stopped.RetiredFrom(v.Active, s.SourceRuntime.CRI.Identity)
}

func (s state) keepsServiceHandoff(n state) bool {
	if !n.validServiceHandoff() || (s.LiveService == nil) != (n.LiveService == nil) {
		return false
	}
	if s.LiveService == nil {
		return true
	}
	before, after := *s.LiveService, *n.LiveService
	if n.Phase == "Activated" {
		after.Selected, after.Held, after.Serving = nil, nil, nil
	}
	if n.Phase == "Committed" {
		after.Retired, after.Stopped = nil, nil
	}
	return reflect.DeepEqual(before, after)
}

var errServiceAudit = errors.New("unverified phase, gated destination or source retirement during Service switch")

// An observation is read-only and never authorizes a second publication.
// No raw Kubernetes object or selector leaves the private input pipe.
func (l *ledger) auditService(tx string, in io.Reader, out io.Writer) error {
	var s state
	if !pipe(in) || !txID.MatchString(tx) || !l.Seen[tx] || l.Owners == nil || json.Unmarshal(l.Current, &s) != nil ||
		s.Tx != tx || s.Namespace != l.Namespace || s.LiveService == nil || s.LiveTemplate == nil ||
		!s.validGuard() || !s.validLayout() || !s.VerificationGated || s.SourceRetired || s.Before != s.After ||
		!s.residentMatches(s.Before) || !s.taskCRI(s.Destination, s.DestinationRuntime, true) ||
		s.Destination.Node != s.Target || s.Destination.Name != s.Candidate.Name {
		return errServiceAudit
	}
	var input struct {
		Stage   string
		View    json.RawMessage
		Stopped *cristatus.PodScope
	}
	const max = 8 << 20
	raw, err := io.ReadAll(io.LimitReader(in, max+1))
	if err != nil || len(raw) > max || json.Unmarshal(raw, &input) != nil {
		return errServiceAudit
	}
	if input.Stage == plan.Retired {
		if s.Phase != "Activated" || input.Stopped == nil || !input.Stopped.RetiredFrom(s.LiveService.Active, s.SourceRuntime.CRI.Identity) {
			return errServiceAudit
		}
	} else if s.Phase != "Publishing" || input.Stopped != nil {
		return errServiceAudit
	}
	observed, err := s.handoff().Inspect(input.Stage, input.View)
	if err != nil {
		return err
	}
	if input.Stage == plan.Retired {
		want := *s.LiveService.Serving
		want.Stage = plan.Retired
		if observed != want {
			return errServiceAudit
		}
	}
	return json.NewEncoder(out).Encode(observed)
}
