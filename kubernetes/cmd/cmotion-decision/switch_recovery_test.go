package main

import (
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/restoregate"
)

func switchSteps(t *testing.T) []state {
	t.Helper()
	s := waitingFor(t, true)
	transition(t, &s, "Commit", func(n *state) {
		task := dst
		task.Name, task.Container, task.Node = n.Candidate.Name, n.Source.Container, n.Target
		n.Destination, n.DestinationRuntime = observedCRI(task, n.Candidate.UID, "cmotion", "f")
		n.DestinationRuntime.Layout, n.DestinationSpec = n.Origin.Layout, n.SourceSpec
		n.StoppedLayout = &stoppedLayout{n.Source.UID, n.Candidate.UID, n.Candidate.ID, n.Origin.Layout}
		n.LayoutComparison = &executionComparison{ProcessLayout: "match", ApplicationContinuity: "unverified"}
		n.VerificationGated, n.After = true, n.Before
		markChoice(n, restoregate.Grant)
		a := *n.WaitingPod
		a.State = "active"
		n.StartedPod = &a
	})
	r := s.SourceRoutes.Services[0]
	states := []state{s}
	step := func(phase string, edit func(*state, *serviceHandoff)) {
		t.Helper()
		transition(t, &s, phase, func(n *state) {
			v := *n.LiveService
			edit(n, &v)
			n.LiveService = &v
		})
		states = append(states, s)
	}
	step("Publishing", func(n *state, v *serviceHandoff) {
		v.Selected = &plan.RouteObservation{Stage: plan.Select, Service: r.Service, Configuration: r.Configuration,
			ReadyUID: n.Source.UID, DestinationUID: n.Destination.UID, SelectorTerms: n.LiveTemplate.SelectorTerms}
	})
	step("Switching", func(n *state, v *serviceHandoff) {
		h := *v.Selected
		h.Stage, h.ReadyUID, h.Configuration, h.Service.Version = plan.Held, "", strings.Repeat("9", 64), "2"
		v.Held = &h
	})
	step("Resuming", func(n *state, v *serviceHandoff) {
		a := *v.Held
		a.ReadyUID, a.Stage = n.Destination.UID, plan.Serving
		v.Serving = &a
		r.Membership = plan.Membership(n.Destination.UID)
		r.Configuration, r.Service = a.Configuration, a.Service
		n.ResumeRoutes = &plan.RoutePlan{Services: []plan.ServiceRoute{r}}
	})
	step("Activated", func(n *state, v *serviceHandoff) {
		n.RouteVerified = true
		n.Resumed = progress{Count: 13, Chain: fmt.Sprintf("%x", sha1.Sum([]byte(n.Held.Chain+":13"))), ReleaseTx: n.Tx, ReleaseHoldUS: 1241}
		w := n.After
		w.Count, w.Offset, w.Chain = n.Resumed.Count, n.Resumed.Count, n.Resumed.Chain
		n.FirstWrite = &firstWrite{Witness: w}
	})
	step("Committed", func(n *state, v *serviceHandoff) {
		d := *v.Serving
		d.Stage = plan.Retired
		stopped := v.Active
		stopped.State = "retired"
		v.Retired, v.Stopped = &d, &stopped
		n.SourceRetired = true
		n.HTTPStream = &progress{Count: 14, Chain: fmt.Sprintf("%x", sha1.Sum([]byte(n.Resumed.Chain+":14")))}
		n.FinalSpec = n.SourceSpec
		r.Configuration, r.Service.Version = n.SourceRoutes.Services[0].Configuration, "3"
		n.FinalRoutes = &plan.RoutePlan{Services: []plan.ServiceRoute{r}}
	})
	return states
}

func TestGuardedHTTPPublication(t *testing.T) {
	all := switchSteps(t)
	for i, s := range all[1:5] {
		if action, err := s.recovery(); err != nil || action != "inspect-publication" {
			t.Fatal(s.Phase, action, err)
		}
		if i < 3 && s.advance(all[i+3]) == nil {
			t.Fatal("skipped boundary", s.Phase)
		}
		for k, edit := range []func(*state){
			func(n *state) { n.LiveService.Selected = nil },
			func(n *state) { n.LiveService.Selected.Service.Version = "changed" },
			func(n *state) { n.SupervisedRelay = false },
			func(n *state) { n.SourceRetired = true },
			func(n *state) { n.RouteVerified = !n.RouteVerified },
			func(n *state) { n.Resumed.Count++ },
			func(n *state) { n.Held.ReleaseTx = "" },
			func(n *state) { n.RestoreDecision.Action = restoregate.Withdraw },
			func(n *state) { n.DestinationRuntime.CRI.PID++ },
			func(n *state) { n.Before.FD++ },
			func(n *state) {
				n.LiveService.Held = all[2].LiveService.Held
				if i > 0 {
					n.LiveService.Held = nil
				}
			},
			func(n *state) {
				if i > 1 {
					n.ResumeRoutes.Services[0].Service.Version = "different"
				} else {
					n.ResumeRoutes = all[3].ResumeRoutes
				}
			},
			func(n *state) {
				if i == 3 {
					n.FirstWrite.Witness.Offset++
				} else {
					n.FirstWrite = all[4].FirstWrite
				}
			},
		} {
			data, err := json.Marshal(s)
			var n state
			if err != nil || json.Unmarshal(data, &n) != nil {
				t.Fatal("cannot clone record")
			}
			edit(&n)
			if _, err := n.recovery(); err == nil || all[i].advance(n) == nil {
				t.Fatal("accepted changed record", s.Phase, k)
			}
		}
	}
	end := all[5]
	for i, late := range []*progress{nil, &end.Resumed, {Count: 14, Chain: end.Resumed.Chain}, {Count: 1 << 30, Chain: end.Resumed.Chain}} {
		n := end
		n.HTTPStream = late
		if all[4].advance(n) == nil {
			t.Fatal("unproven HTTP stream", i)
		}
	}
	end.FirstWrite = nil
	if all[4].advance(end) == nil {
		t.Fatal("lost first-write evidence")
	}
}
