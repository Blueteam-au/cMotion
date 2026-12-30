package main

import (
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func observedSwitch(t *testing.T) (state, state, state) {
	t.Helper()
	s, _ := templateFixture(t)
	identity := s.SourceRuntime.CRI.Identity
	original := cristatus.PodScope{UID: identity.UID, ID: identity.ID, Sandbox: identity.Sandbox, Endpoint: tx,
		RuntimeVersion: identity.RuntimeVersion, State: "active"}
	s.LiveService = &serviceHandoff{Active: original}
	s.LiveTemplate = &templateReceipt{Name: "copy-" + tx[:12], SelectorTerms: 2, SourceVersion: "111"}
	s.Destination = dst
	s.Phase = "Publishing"
	start := s
	v := serviceHandoff{Active: original}
	s.LiveService = &v
	s.Phase = "Activated"
	s.RouteVerified = true
	prev := s.SourceRoutes.Services[0]
	first := plan.RouteObservation{Stage: plan.Select, Service: prev.Service, Configuration: prev.Configuration,
		ReadyUID: s.Source.UID, DestinationUID: dst.UID, SelectorTerms: 2}
	held := first
	held.Stage, held.ReadyUID, held.Configuration, held.Service.Version = plan.Held, "", strings.Repeat("c", 64), "121"
	serving := held
	serving.Stage, serving.ReadyUID = plan.Serving, dst.UID
	v.Selected, v.Held, v.Serving = &first, &held, &serving
	end := s
	final := v
	end.LiveService = &final
	end.Phase = "Committed"
	end.SourceRetired = true
	original.State = "retired"
	stopped := serving
	stopped.Stage = plan.Retired
	final.Retired, final.Stopped = &stopped, &original
	return start, s, end
}

func TestSwitchReceipt(t *testing.T) {
	start, active, end := observedSwitch(t)
	if !start.validServiceHandoff() || !start.keepsServiceHandoff(active) || !active.keepsServiceHandoff(end) {
		t.Fatal("rejected exact Service observations")
	}
	for i, damage := range []func(*state){
		func(n *state) { n.LiveService = nil },
		func(n *state) { n.LiveService.Active.ID = tx },
		func(n *state) { n.LiveService.Selected.Service.Version = "lost" },
		func(n *state) { n.LiveService.Selected.Configuration = n.LiveService.Held.Configuration },
		func(n *state) { n.LiveService.Held.Service.UID = "unrelated" },
		func(n *state) { n.LiveService.Held.ReadyUID = n.Source.UID },
		func(n *state) { n.LiveService.Serving.Service.Version = "999" },
		func(n *state) { n.LiveService.Serving.DestinationUID = n.Source.UID },
		func(n *state) { n.LiveService.Serving.SelectorTerms = 1 },
		func(n *state) { n.LiveService.Serving = nil },
		func(n *state) { n.LiveService.Stopped = &n.LiveService.Active },
		func(n *state) { n.SourceRetired = true },
		func(n *state) { n.RouteVerified = false },
	} {
		before, n, _ := observedSwitch(t)
		damage(&n)
		if before.keepsServiceHandoff(n) {
			t.Fatal("accepted unverified publication", i)
		}
	}
	for i, damage := range []func(*state){
		func(n *state) { n.LiveService.Stopped = nil },
		func(n *state) { n.LiveService.Stopped.Endpoint = dst.ID },
		func(n *state) { n.LiveService.Stopped.State = "active" },
		func(n *state) { n.LiveService.Retired = nil },
		func(n *state) { n.LiveService.Retired.Configuration = tx },
		func(n *state) { n.LiveService.Retired.Service.Version = "123" },
		func(n *state) { n.SourceRetired = false },
	} {
		_, before, n := observedSwitch(t)
		damage(&n)
		if before.keepsServiceHandoff(n) {
			t.Fatal("accepted unverified retirement", i)
		}
	}
}
