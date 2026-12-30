package main

import (
	"encoding/json"
	"testing"
)

func TestPlacementProofBoundaries(t *testing.T) {
	var p workloadPolicy
	if err := json.Unmarshal([]byte(`{
		"selector":{"pool":"lab"},"affinity":{"nodeAffinity":{"required":"test"}},
		"resources":{"requests":{"cpu":"25m"},"limits":{"cpu":"500m"}},
		"tolerations":[{"effect":"NoSchedule"}],"readiness":{"tcpSocket":{"port":6379}}
	}`), &p); err != nil {
		t.Fatal(err)
	}
	s := fresh()
	s.OriginalPolicy = &p
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	s.OriginalPolicy.Selector["kubernetes.io/hostname"] = "worker-a"
	if s.start() == nil {
		t.Fatal("pre-existing hostname restriction")
	}
	delete(p.Selector, "kubernetes.io/hostname")
	for _, step := range []struct {
		phase string
		field func(*state) **workloadPolicy
	}{
		{"Reserved", func(s *state) **workloadPolicy { return &s.ReservedPolicy }},
		{"Commit", func(s *state) **workloadPolicy { return &s.ReadyPolicy }},
		{"Activated", func(s *state) **workloadPolicy { return &s.PublishedPolicy }},
	} {
		n := s
		n.Phase = step.phase
		if s.preservesPolicy(n) {
			t.Fatal("missing policy", step.phase)
		}
		*step.field(&n) = &workloadPolicy{}
		if s.preservesPolicy(n) {
			t.Fatal("modified policy", step.phase)
		}
		*step.field(&n) = &p
		n.Phase = "Copying"
		if s.preservesPolicy(n) {
			t.Fatal("premature evidence", step.phase)
		}
		n.Phase = step.phase
		if !s.preservesPolicy(n) {
			t.Fatal("valid observation rejected", step.phase)
		}
		s = n
	}
	n := s
	n.Phase = "Committed"
	n.ReservedPolicy = nil
	if s.preservesPolicy(n) {
		t.Fatal("discarded evidence")
	}
}
