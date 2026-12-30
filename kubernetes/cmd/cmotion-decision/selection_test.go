package main

import (
	"strings"
	"testing"
)

func isolated() state {
	s := fresh()
	s.ServiceIsolation = true
	return s
}

func TestReleaseReceipt(t *testing.T) {
	s := isolated()
	s.RuntimeFirst = true
	if !s.initialSelection() {
		t.Fatal("isolated release omitted")
	}
	s.Candidate.UID, s.Candidate.ID = dst.UID, dst.ID
	s.Rounds = []layer{{}, {}, {Layer: "final", Digest: src.ID}}
	n := s
	n.Phase = "Commit"
	if s.checkRelease(n) {
		t.Fatal("missing release")
	}
	r := runtimeRelease{dst.UID, dst.ID, s.Tx, src.ID}
	n.Release = &r
	if !s.checkRelease(n) {
		t.Fatal("valid receipt rejected")
	}
	r.Tx = dst.ID
	if s.checkRelease(n) {
		t.Fatal("another transaction's release")
	}
	r.Tx = s.Tx
	n.Phase = "Restoring"
	if s.checkRelease(n) || n.initialSelection() || n.isolatedBeforeRestore() {
		t.Fatal("premature release")
	}
}

func TestServiceIsolation(t *testing.T) {
	s := isolated()
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*state){
		func(s *state) { s.Group = &group{} },
		func(s *state) { s.Storage = "local" },
		func(s *state) { s.Kind = "Deployment" },
		func(s *state) { s.DirectTCP = true },
		func(s *state) { s.OriginalPolicy = &workloadPolicy{} },
		func(s *state) { s.ReservedRoute = &selection{} },
	} {
		n := s
		edit(&n)
		if n.initialSelection() {
			t.Fatal("unexpected qualification")
		}
	}
	name := "copy-" + s.Tx[:12]
	shape := selection{Service: s.Service, CandidateUID: dst.UID, Selector: map[string]string{"app": s.App},
		Labels: map[string]string{"app": name, routeLabel: name}, Subscribers: []string{},
		Selected: []string{src.UID}, Endpoints: []string{src.UID}, EndpointIP: src.IP}
	n := s
	n.Candidate.UID = dst.UID
	n.Candidate.Name = name
	n.Phase = "Reserved"
	if s.checkSelection(n) {
		t.Fatal("missing isolation receipt")
	}
	n.ReservedRoute = &shape
	if !s.checkSelection(n) {
		t.Fatal("reservation failed")
	}
	for _, edit := range []func(*selection){
		func(o *selection) { o.Service.UID = "recreated" },
		func(o *selection) { o.Service.IP = "redirected" },
		func(o *selection) { o.CandidateUID = src.UID },
		func(o *selection) { o.CandidateReady = true },
		func(o *selection) { o.Subscribers = nil },
		func(o *selection) { o.Subscribers = []string{"other"} },
		func(o *selection) { o.Selector = map[string]string{"app": name} },
		func(o *selection) { o.Labels = map[string]string{"app": s.App} },
		func(o *selection) { o.Selected = []string{src.UID, dst.UID} },
		func(o *selection) { o.Endpoints = []string{dst.UID} },
		func(o *selection) { o.EndpointIP = dst.IP },
	} {
		bad := shape
		edit(&bad)
		changed := n
		changed.ReservedRoute = &bad
		if s.checkSelection(changed) {
			t.Fatal("bad isolation accepted")
		}
	}
	s = n
	n.Phase = "Restoring"
	if s.checkSelection(n) || n.isolatedBeforeRestore() {
		t.Fatal("missing permit check")
	}
	n.RestoreRoute = &shape
	if !s.checkSelection(n) || !n.isolatedBeforeRestore() {
		t.Fatal("valid permit rejected")
	}
	s = n
	n.Destination = dst
	n.Destination.Name = name
	ready := shape
	ready.CandidateReady = true
	n.Phase = "Commit"
	n.VerifiedRoute = &ready
	if !s.checkSelection(n) {
		t.Fatal("verified but unselected")
	}
	s = n
	n.Phase = "Publishing"
	n.PublishingRoute = &ready
	if !s.checkSelection(n) {
		t.Fatal("publishing guard")
	}
	s = n
	n.Phase = "Activated"
	switched := selection{Service: s.Service, CandidateUID: dst.UID, CandidateReady: true,
		Selector: map[string]string{routeLabel: name}, Labels: map[string]string{"app": s.App, routeLabel: name},
		Subscribers: []string{s.Service.UID}, Selected: []string{dst.UID}, Endpoints: []string{dst.UID}, EndpointIP: dst.IP}
	n.ActiveRoute = &switched
	if !s.checkSelection(n) {
		t.Fatal("missing destination publication")
	}
	s = n
	n.Phase = "Committed"
	n.FinalRoute = &switched
	if s.checkSelection(n) {
		t.Fatal("temporary selector left on Service")
	}
	done := switched
	done.Labels = map[string]string{"app": s.App}
	done.Selector = done.Labels
	n.FinalRoute = &done
	if !s.checkSelection(n) {
		t.Fatal("restored Service")
	}
	n.Tx = strings.Repeat("b", 64)
	if s.checkSelection(n) {
		t.Fatal("changed stage identity")
	}
}
