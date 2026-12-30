package main

import (
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

func reservationPair() (state, state) {
	s := fresh()
	s.Source, s.SourceRuntime = observedCRI(src, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "", "e")
	s.SubjectUID = s.Source.UID
	s.SourceRoutes = &plan.RoutePlan{}
	s.DirectCRI = true
	s.Phase = "Copying"
	s.PodPreview = &plan.AdmissionAudit{Result: "match", Source: plan.Identity{
		Kind: "Pod", Namespace: s.SourceRuntime.CRI.Namespace, UID: s.Source.UID, Name: s.Source.Name, Version: "111"},
		Class:      &plan.Identity{Kind: "RuntimeClass", Name: "cmotion", UID: "class", Version: "10"},
		Comparison: &replacement.Comparison{Identity: true, Labels: true, Annotations: true, Spec: true}}
	n := s
	n.Phase = "Reserved"
	n.Candidate.UID = dst.UID
	n.Candidate.Name = "copy-" + n.Tx[:12]
	copy := *n.PodPreview
	class, proof := *copy.Class, *copy.Comparison
	copy.Class, copy.Comparison = &class, &proof
	copy.Reservation = &plan.Identity{Kind: "Pod", Name: n.Candidate.Name, Namespace: copy.Source.Namespace, UID: dst.UID, Version: "222"}
	n.PodReservation = &copy
	return s, n
}

func TestReservationClassCannotDisappearOnReturn(t *testing.T) {
	s, n := reservationPair()
	owner := owner{PodRuntimeClass: n.reservationClass()}
	s.PodPreview = nil
	if owner.retainsReservation(s) || !owner.retainsReservation(n) {
		t.Fatal("reservation mode not pinned")
	}
	s, _ = reservationPair()
	s.PodPreview.Class.Version = "changed"
	if owner.retainsReservation(s) {
		t.Fatal("RuntimeClass changed")
	}
}

func TestReservationMatchesRealPodBeforeGate(t *testing.T) {
	s, n := reservationPair()
	if !s.validReservation() || !s.preservesReservation(n) {
		t.Fatal("matching reservation refused")
	}
	for i, edit := range []func(*state){
		func(s *state) { s.PodReservation = nil }, func(s *state) { s.PodPreview = nil },
		func(s *state) { s.PodReservation.Comparison.Spec = false },
		func(s *state) { s.PodReservation.Reservation.Name = "another" },
		func(s *state) { s.PodReservation.Reservation.UID = s.Source.UID },
		func(s *state) { s.PodReservation.Reservation.Version = "" },
		func(s *state) { s.PodReservation.Source.Version = "new" },
		func(s *state) { s.PodReservation.Source.Namespace = "other" },
		func(s *state) { s.PodReservation.Class.UID = "other" },
		func(s *state) { s.PodReservation.Result = "unavailable" },
		func(s *state) { s.SourceRuntime.CRI.Namespace = "another" },
		func(s *state) { s.SourceRoutes = nil }, func(s *state) { s.Kind = "Deployment" },
		func(s *state) { s.Storage = "local" }, func(s *state) { s.DirectCRI = false },
		func(s *state) { s.ServiceIsolation = true }, func(s *state) { s.Tx = dst.ID },
		func(s *state) { s.Phase = "SandboxReady" },
	} {
		s, n = reservationPair()
		edit(&n)
		if s.preservesReservation(n) {
			t.Fatal("invalid reservation", i)
		}
	}
	s, n = reservationPair()
	next := n
	next.Phase = "SandboxReady"
	if !n.preservesReservation(next) {
		t.Fatal("lost held reservation")
	}
	next.PodReservation = nil
	if n.preservesReservation(next) {
		t.Fatal("dropped proof after scheduling")
	}
	s.PodPreview.Reservation = n.PodReservation.Reservation
	if s.validReservation() {
		t.Fatal("dry run carried a real reservation")
	}
}
