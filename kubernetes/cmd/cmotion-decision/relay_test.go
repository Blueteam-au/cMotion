package main

import (
	"crypto/sha1"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func relayRoutes(uid string) *plan.RoutePlan {
	return &plan.RoutePlan{Services: []plan.ServiceRoute{
		observedService("redis", "service", uid),
		observedService("redis-pool", "pool", uid, "peer"),
	}}
}

func relayAt(phase string) state {
	s := paired()
	s.Source, s.SourceRuntime = observedCRI(s.Source, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "", "e")
	s.Destination, s.DestinationRuntime = observedCRI(dst, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "cmotion", "f")
	s.Phase, s.SupervisedRelay, s.DirectCRI, s.VerificationGated, s.SourceRetired = phase, true, true, true, true
	s.Candidate.UID, s.Candidate.ID, s.Candidate.Name = s.Destination.UID, s.Destination.ID, s.Destination.Name
	s.SourceRoutes = relayRoutes(s.Source.UID)
	s.SourceSpec, s.DestinationSpec = tx, tx
	s.Origin = origin{UID: s.Source.UID, ID: s.Source.ID, ServiceUID: s.Service.UID, RunID: strings.Repeat("b", 40),
		Hostname: s.Source.Name, ResidentSHA256: tx, SpecSHA256: tx, ParentUID: s.Control.UID, ControllerUID: s.SubjectUID}
	s.Held = progress{Count: 100, Chain: strings.Repeat("c", 40), ReleaseTx: tx}
	s.Before = witness{RunID: s.Origin.RunID, Hostname: s.Origin.Hostname, ResidentSHA256: tx, Count: 100, Chain: s.Held.Chain}
	s.After = s.Before
	s.SiblingGated = &peerSample{Identity: s.Sibling.Identity, Count: 43}
	if phase != "Publishing" {
		s.ResumeRoutes = relayRoutes(s.Destination.UID)
	}
	if phase == "Activated" {
		s.Resumed = progress{ReleaseTx: tx, ReleaseHoldUS: 1000, Count: 101, Chain: fmt.Sprintf("%x", sha1.Sum([]byte(s.Held.Chain+":101")))}
		s.RouteVerified = true
		s.SiblingAfter = &peerSample{Identity: s.Sibling.Identity, Count: 44}
	}
	return s
}

func TestSupervisedPublication(t *testing.T) {
	a, b, c := relayAt("Publishing"), relayAt("Resuming"), relayAt("Activated")
	if !slices.Equal(a.next(), []string{"Resuming"}) || !slices.Equal(b.next(), []string{"Activated"}) ||
		!a.checkRelay(b) || !b.checkRelay(c) || a.advance(c) == nil {
		t.Fatal("missing first-write permit")
	}
	for _, phase := range []string{"Publishing", "Resuming", "Activated"} {
		s := relayAt(phase)
		if action, err := s.recovery(); err != nil || action != "inspect-publication" {
			t.Fatal(phase, action, err)
		}
		for i, edit := range []func(*state){
			func(s *state) { s.SupervisedRelay = false },
			func(s *state) { s.Held.ReleaseTx = strings.Repeat("d", 64) },
			func(s *state) { s.SourceRetired = false },
			func(s *state) { s.VerificationGated = false },
			func(s *state) { s.Source.ID = s.Destination.ID },
			func(s *state) { s.Before.Chain = "changed" },
			func(s *state) { s.After.ResidentSHA256 = "changed" },
			func(s *state) { s.SiblingGated.Count = 42 },
			func(s *state) { s.DestinationRuntime.CRI.PID++ },
			func(s *state) { s.RouteVerified = !s.RouteVerified },
			func(s *state) { s.Storage = "local" },
			func(s *state) { s.ResumeRoutes = relayRoutes(s.Source.UID) },
			func(s *state) { s.Resumed.Count++ },
			func(s *state) { s.Resumed.Chain = s.Held.Chain },
			func(s *state) { s.Resumed.ReleaseTx = "stale" },
		} {
			bad := relayAt(phase)
			edit(&bad)
			if op, err := bad.recovery(); err == nil {
				t.Error(phase, i, op)
			}
		}
	}
	bad := relayAt("Resuming")
	bad.ResumeRoutes.Services[1].Configuration = strings.Repeat("f", 64)
	if a.checkRelay(bad) || bad.checkRelay(c) {
		t.Fatal("pool configuration drift")
	}
}

func TestNoLateSupervision(t *testing.T) {
	s := fresh()
	n := s
	n.SupervisedRelay = true
	if n.start() == nil || s.checkRelay(n) {
		t.Fatal("unsupported or late opt-in")
	}
	n = s
	n.Held.ReleaseTx = tx
	if n.start() == nil || s.checkRelay(n) {
		t.Fatal("undeclared release")
	}
}
