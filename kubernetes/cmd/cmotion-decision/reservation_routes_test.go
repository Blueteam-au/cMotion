package main

import (
	"encoding/json"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func TestPinReservationNetwork(t *testing.T) {
	intent := json.RawMessage(`{"reservationRoutes":{}}`)
	waiting := json.RawMessage(`{"reservationRoutes":{"waiting":{"ip":"10.42.2.2"}}}`)
	first := json.RawMessage(`{"reservationRoutes":{"waiting":{"ip":"10.42.2.2"},"source":{"readyUID":"old"}}}`)
	if err := pin(intent, waiting); err != nil {
		t.Fatal(err)
	}
	if err := pin(waiting, first); err != nil {
		t.Fatal(err)
	}
	for _, changed := range []json.RawMessage{
		intent, waiting, json.RawMessage(`{"reservationRoutes":{"waiting":{"ip":"10.42.2.3"},"source":{"readyUID":"old"}}}`),
		json.RawMessage(`{"reservationRoutes":{"waiting":{"ip":"10.42.2.2"},"source":{"readyUID":"other"}}}`),
	} {
		if pin(first, changed) == nil {
			t.Fatal("changed reservation audit")
		}
	}
}

func TestReservationScopeCannotDisappear(t *testing.T) {
	s := frozenChoice(t, true, true)
	r := s.SourceRoutes.Services[0]
	w := cristatus.WaitingSandbox{Scope: *s.WaitingPod, IP: "10.43.2.12", Namespace: s.SourceRuntime.CRI.Namespace, Name: s.Candidate.Name, Handler: "cmotion"}
	selected := plan.RouteObservation{Stage: plan.BeforeEviction, Service: r.Service, Configuration: r.Configuration, ReadyUID: s.Source.UID, DestinationUID: w.Scope.UID, SelectorTerms: s.LiveTemplate.SelectorTerms}
	s.ReservationRoutes = &reservationRoutes{Waiting: &w, Source: &selected}
	if !s.validGuard() {
		t.Fatal("incomplete scope")
	}
	for _, alter := range []func(*reservationRoutes){
		func(v *reservationRoutes) { v.Waiting = nil },
		func(v *reservationRoutes) { v.Waiting.IP = s.SourceRuntime.CRI.IP },
		func(v *reservationRoutes) { v.Waiting.IP = "10.43.2.13" },
		func(v *reservationRoutes) { v.Source = nil },
		func(v *reservationRoutes) { v.Source.ReadyUID = w.Scope.UID },
		func(v *reservationRoutes) { v.Source.Configuration = "changed" },
		func(v *reservationRoutes) { v.Source.Service.Version = "changed" },
		func(v *reservationRoutes) { v.Vacant = &selected },
	} {
		bad := s
		copyW, copySource := w, selected
		bad.ReservationRoutes = &reservationRoutes{Waiting: &copyW, Source: &copySource}
		alter(bad.ReservationRoutes)
		if s.keepsReservationRoutes(bad) {
			t.Fatal("unrelated reservation")
		}
	}
	n := s
	n.ReservationRoutes = nil
	if s.keepsReservationRoutes(n) || n.keepsReservationRoutes(s) {
		t.Fatal("route policy changed")
	}
}
