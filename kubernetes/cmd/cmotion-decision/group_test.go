package main

import (
	"strings"
	"testing"
)

func duo() state {
	s := fresh()
	s.App = "memory"
	s.Source.Container = "memcached"
	s.SourceRuntime = process{QoS: "Burstable", Sandbox: strings.Repeat("1", 64), PID: 10}
	s.Group = &group{Layout: "sidecar", Tx: strings.Repeat("2", 64), Source: src,
		SourceRuntime: process{QoS: "Burstable", Sandbox: s.SourceRuntime.Sandbox, PID: 11}}
	s.Group.Source.ID = strings.Repeat("3", 64)
	return s
}

func TestPodGroupStart(t *testing.T) {
	for _, mode := range []string{"regular", "sidecar"} {
		s := duo()
		s.Group.Layout = mode
		if err := s.start(); err != nil {
			t.Fatal(err)
		}
	}
	for _, alter := range []func(*state){
		func(s *state) { s.Group.Source.Name = "other" }, func(s *state) { s.Group.Source.UID = "other" },
		func(s *state) { s.Group.Tx = s.Tx }, func(s *state) { s.Group.Source.ID = s.Source.ID },
		func(s *state) { s.Group.SourceRuntime.PID = s.SourceRuntime.PID },
		func(s *state) { s.Group.SourceRuntime.Sandbox = tx }, func(s *state) { s.Group.Layout = "init" },
		func(s *state) { s.Storage = "local" }, func(s *state) { s.Kind = "Deployment" },
	} {
		s := duo()
		alter(&s)
		if err := s.start(); err == nil {
			t.Fatal("accepted invalid group")
		}
	}
}

func TestBothProcessesRequired(t *testing.T) {
	s := duo()
	g := s.Group
	g.Held = progress{Count: 6, Chain: strings.Repeat("4", 40)}
	g.Before = witness{Count: 6, Chain: g.Held.Chain, Hostname: "one", RunID: strings.Repeat("5", 40)}
	s.Before = witness{Hostname: "one", RunID: strings.Repeat("6", 40)}
	s.Phase = "Freezing"
	if err := s.checkGroup(s); err != nil {
		t.Fatal(err)
	}
	s.Phase = "Restoring"
	n := s
	peer := *g
	n.Group, n.Phase = &peer, "Commit"
	n.Destination = dst
	n.Destination.Container = "memcached"
	n.DestinationRuntime = process{QoS: "Burstable", Sandbox: strings.Repeat("7", 64), PID: 12}
	peer.Destination = dst
	peer.Destination.ID = strings.Repeat("8", 64)
	peer.DestinationRuntime = process{QoS: "Burstable", Sandbox: n.DestinationRuntime.Sandbox, PID: 13}
	peer.After = peer.Before
	if err := s.checkGroup(n); err != nil {
		t.Fatal(err)
	}
	for _, alter := range []func(*state){
		func(s *state) { s.Group = nil }, func(s *state) { s.Group.After.Count++ },
		func(s *state) { s.Group.After.RunID = s.Before.RunID },
		func(s *state) { s.Group.DestinationRuntime.Sandbox = tx },
		func(s *state) { s.Group.Destination.Image = "changed" },
		func(s *state) { s.Group.Destination.ID = s.Group.Source.ID },
		func(s *state) { s.Group.Destination.IP = "changed" },
		func(s *state) { s.Rounds = []layer{{Layer: "initial", Digest: tx, Bytes: 23}} },
	} {
		bad, copy := n, peer
		bad.Group = &copy
		alter(&bad)
		if err := s.checkGroup(bad); err == nil {
			t.Fatal("accepted partial restore")
		}
	}
	n.Phase, n.RouteVerified = "Activated", true
	peer.RouteVerified = true
	if n.checkGroup(n) == nil {
		t.Fatal("missing second receipt")
	}
	peer.Resumed = progress{Count: 7, Chain: strings.Repeat("9", 40)}
	if err := n.checkGroup(n); err != nil {
		t.Fatal(err)
	}
	n.Phase = "Committed"
	o := n.groupOwner()
	peer.Source = peer.Destination
	if !o.matches(&peer) || o.continues(&peer) {
		t.Fatal("missed regressing count")
	}
	peer.Before.Count++
	if !o.continues(&peer) {
		t.Fatal("inconsistent owner after commit")
	}
	peer.Before.RunID = s.Before.RunID
	if o.continues(&peer) || o.matches(nil) {
		t.Fatal("role or membership changed")
	}
}
