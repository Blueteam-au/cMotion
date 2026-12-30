package main

import (
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func paired() state {
	s := fresh()
	s.Kind, s.SubjectUID = "Deployment", "deployment"
	s.Control = &control{ServiceAccountUID: creatorUID, WebhookUID: webhookUID, WebhookVersion: "1", UID: "rs", Name: "web-abcd", Revision: "abcd", BudgetUID: "budget", Slot: "1"}
	s.Sibling = &peerSample{Identity: peerIdentity{Task: task{UID: "peer", Name: "another", Node: "b",
		Image: s.Source.Image, Container: s.Source.Container, QoS: s.Source.QoS, ID: strings.Repeat("d", 64), IP: "10.0.0.3"},
		Owner: "rs", RunID: strings.Repeat("e", 40), Service: service{"peer-svc", "10.1.1.2"},
		Pool: service{"pool", "10.1.1.3"}}, Count: 42}
	return s
}

func TestControllerMember(t *testing.T) {
	if err := paired().start(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*state){
		func(s *state) { s.Control = nil },
		func(s *state) { s.Control.UID = s.SubjectUID },
		func(s *state) { s.Control.Revision = "" },
		func(s *state) { s.Control.Slot = "2" },
		func(s *state) { s.Sibling = nil },
		func(s *state) { s.Sibling.Identity.Task.ID = s.Source.ID },
		func(s *state) { s.Sibling.Identity.Service = s.Service },
		func(s *state) { s.Sibling.Identity.Pool.IP = s.Service.IP },
		func(s *state) { s.Sibling.Identity.Task.Node = "other" },
		func(s *state) { s.SiblingGated = s.Sibling },
		func(s *state) { s.Sibling.Count = 0 },
	} {
		s := paired()
		change(&s)
		if s.start() == nil {
			t.Error("admitted invalid controller member")
		}
	}
	s := paired()
	s.Kind, s.SubjectUID, s.Control.UID, s.Control.Name, s.Sibling.Identity.Owner = "StatefulSet", "set", "set", "store", "set"
	s.Source.Name, s.Sibling.Identity.Task.Name = "store-1", "store-0"
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	s.Sibling.Identity.Task.Name = "store-2"
	if s.start() == nil {
		t.Fatal("peer ordinal changed")
	}
}

func TestPeerContinuity(t *testing.T) {
	s := paired()
	next := s
	next.Phase = "Commit"
	if s.checkSibling(next) {
		t.Fatal("missing sample during gated restore")
	}
	next.SiblingGated = &peerSample{s.Sibling.Identity, 43}
	if !s.checkSibling(next) {
		t.Fatal("failed valid gated progress")
	}
	next.SiblingGated.Count = 42
	if s.checkSibling(next) {
		t.Fatal("stalled peer")
	}
	next.SiblingGated.Count = 43
	s = next
	next.Phase = "Activated"
	next.SiblingAfter = &peerSample{s.Sibling.Identity, 44}
	if !s.checkSibling(next) {
		t.Fatal("failed valid publication")
	}
	next.SiblingAfter.Identity.Task.UID = "other"
	if s.checkSibling(next) {
		t.Fatal("accepted a different peer")
	}
	next.SiblingAfter.Identity = s.Sibling.Identity
	next.Before.RunID = s.Sibling.Identity.RunID
	if s.checkSibling(next) {
		t.Fatal("duplicated execution identity")
	}
}

func TestMovingSecondMember(t *testing.T) {
	n := paired()
	i := n.Sibling.Identity
	c := *n.Control
	c.Slot = "0"
	o := owner{Kind: n.Kind, Storage: n.Storage, SubjectUID: n.SubjectUID, Task: i.Task, Service: i.Service, Pool: i.Pool,
		RunID: i.RunID, Writes: 41, Control: &c}
	planRow := plan.PodPlan{Revision: c.Revision, Budgets: []plan.Budget{{Identity: plan.Identity{UID: c.BudgetUID}}},
		Owners: []plan.Identity{{Kind: "ReplicaSet", UID: c.UID, Name: c.Name}, {Kind: "Deployment", UID: n.SubjectUID}}}
	l := ledger{Owners: map[string]owner{"first": o}}
	if !l.distinctMember(n) || !o.controls(planRow) {
		t.Fatal("valid peer or controller chain rejected")
	}
	planRow.Owners[1].UID = "other"
	if o.controls(planRow) {
		t.Fatal("accepted another deployment")
	}
	for _, change := range []func(*state){
		func(s *state) { s.Sibling.Identity.Task.UID = "replaced" },
		func(s *state) { s.Control.Slot = "0" },
		func(s *state) { s.Control.Revision = "new" },
		func(s *state) { s.Sibling.Count = 40 },
		func(s *state) { s.Service = i.Service },
		func(s *state) { s.Sibling.Identity.Pool.UID = "new" },
		func(s *state) { s.Sibling.Identity.RunID = strings.Repeat("c", 40) },
	} {
		bad := paired()
		change(&bad)
		if l.distinctMember(bad) {
			t.Fatal("ignored stale peer, slot, controller or progress")
		}
	}
}
