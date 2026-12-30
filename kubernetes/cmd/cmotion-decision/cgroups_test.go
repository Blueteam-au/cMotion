package main

import "testing"

func TestCgroupDriverPinned(t *testing.T) {
	s := fresh()
	s.Profile.SystemdCgroup = true
	if s.start() == nil {
		t.Fatal("profile with wrong driver")
	}
	s.SourceRuntime.SystemdCgroup = true
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	n := s
	n.Phase = "Copying"
	n.Rounds = []layer{{Layer: "initial", Digest: tx, Bytes: 1}}
	if err := s.advance(n); err != nil {
		t.Fatal(err)
	}
	n.SourceRuntime.SystemdCgroup = false
	if s.advance(n) == nil {
		t.Fatal("changed source driver")
	}
	n.SourceRuntime.SystemdCgroup = true
	n.DestinationRuntime.SystemdCgroup = true
	if s.advance(n) == nil {
		t.Fatal("premature destination")
	}
}
