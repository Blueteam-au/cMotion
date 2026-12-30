package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func restartableTrial(phase string) state {
	_, s := reservationPair()
	s.Phase = phase
	s.Source.Container, s.SourceRuntime.CRI.Container = "memcached", "memcached"
	s.PodPreview.RestartPolicy, s.PodReservation.RestartPolicy = "OnFailure", "OnFailure"
	s.SourceRoutes = standaloneRoutes(s.Source.UID)
	s.Candidate.ID = dst.ID
	s.ActivePod = &cristatus.PodScope{UID: s.Source.UID, ID: s.Source.ID, Sandbox: s.SourceRuntime.Sandbox,
		RuntimeVersion: s.SourceRuntime.CRI.RuntimeVersion, Endpoint: tx, State: "active"}
	s.Held = progress{Count: 2, Chain: strings.Repeat("a", 40)}
	s.Before = witness{RunID: strings.Repeat("c", 40), Count: s.Held.Count, Chain: s.Held.Chain, Hostname: src.Name}
	for _, layerName := range []string{"initial", "delta", "final"} {
		s.Rounds = append(s.Rounds, layer{Layer: layerName, Bytes: 1, Digest: tx})
	}
	if phase != "Frozen" {
		subject := s.PodPreview.Source
		s.PodEviction = &subject
	}
	if phase == "Evicted" || phase == "Restoring" {
		s.PodEvicted = true
	}
	if phase == "Restoring" {
		receipt := *s.ActivePod
		receipt.State = "retired"
		s.RetiredPod, s.SourceRetired = &receipt, true
	}
	return s
}

func TestRestartableSourceFence(t *testing.T) {
	s := restartableTrial("Frozen")
	if !s.validPodScope() || slices.Contains(s.next(), "Restoring") || s.advance(restartableTrial("Restoring")) == nil {
		t.Fatal("missing eviction barrier")
	}
	for _, phase := range []string{"Evicting", "Evicted", "Restoring"} {
		n := restartableTrial(phase)
		if err := s.advance(n); err != nil {
			t.Fatal(phase, err)
		}
		want := map[string]string{"Evicted": "complete-eviction", "Restoring": "inspect-restore"}[phase]
		got, err := n.recovery()
		if got != want || (err == nil) != (want != "") {
			t.Fatal(phase, got, err)
		}
		s = n
	}
	for i, change := range []func(*state){
		func(s *state) { s.RetiredPod = nil },
		func(s *state) { s.RetiredPod.Endpoint = strings.Repeat("e", 64) },
		func(s *state) { s.RetiredPod.Sandbox = s.Source.ID },
		func(s *state) { s.RetiredPod.State = "active" },
		func(s *state) { s.ActivePod.RuntimeVersion = "other" },
		func(s *state) { s.ActivePod = nil },
		func(s *state) { s.PodEviction.UID = "replaced" },
		func(s *state) { s.PodEviction.Version = "stale" },
		func(s *state) { s.PodEvicted = false },
		func(s *state) { s.SourceRetired = false },
		func(s *state) { s.SourceRuntime.CRI.Attempt++ },
		func(s *state) { s.Candidate.ID = s.Source.ID },
		func(s *state) { s.Held.Count++ },
		func(s *state) { s.PodPreview.RestartPolicy = "Never" },
		func(s *state) { s.PodReservation.RestartPolicy = "Always" },
		func(s *state) { s.Source.Container = "postgres" },
		func(s *state) { s.Storage = "csi" },
	} {
		bad := restartableTrial("Restoring")
		change(&bad)
		if _, err := bad.recovery(); err == nil || restartableTrial("Evicted").advance(bad) == nil {
			t.Fatal("unconfirmed worker, source or policy accepted", i)
		}
	}
}

func TestRestartableScopeMustSurviveQueueAndRefusal(t *testing.T) {
	s := restartableTrial("EvictionDenied")
	if op, err := s.recovery(); err != nil || op != "rollback" {
		t.Fatal(op, err)
	}
	s.PodEvicted = true
	if _, err := s.recovery(); err == nil {
		t.Fatal("rolled back an accepted request")
	}
	o := owner{Kind: "Pod", RestartPolicy: "Always"}
	if o.controls(plan.PodPlan{}) || o.controls(plan.PodPlan{RestartPolicy: "Never"}) ||
		!o.controls(plan.PodPlan{RestartPolicy: "Always"}) {
		t.Fatal("queued restart policy changed")
	}
}
