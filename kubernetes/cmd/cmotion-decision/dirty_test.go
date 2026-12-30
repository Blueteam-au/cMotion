package main

import "testing"

func TestTrackedHistory(t *testing.T) {
	s := fresh()
	s.DirtyPages = true
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	n := s
	n.Phase = "Copying"
	n.Rounds = []layer{{Layer: "initial", Digest: tx, Method: "pre-dump", Bytes: 4096, PageBytes: 4096}}
	if err := s.advance(n); err != nil {
		t.Fatal(err)
	}
	bad := n
	bad.DirtyPages = false
	if s.advance(bad) == nil || bad.validTracking() {
		t.Fatal("changed mode")
	}
	next := n
	next.Rounds = append(n.Rounds, layer{Layer: "delta", Digest: src.ID, Method: "pre-dump", ParentDigest: tx, PageBytes: 4096})
	if err := n.advance(next); err != nil {
		t.Fatal(err)
	}
	next.Rounds = append(next.Rounds, layer{Layer: "final", Digest: dst.ID, Method: "incremental", ParentDigest: src.ID, PageBytes: 4096, Bytes: 11})
	if !next.validTracking() {
		t.Fatal("valid three-layer history")
	}
	for _, edit := range []func(*state){
		func(s *state) { s.Rounds[0].ParentDigest = tx },
		func(s *state) { s.Rounds[1].PageBytes = 7 },
		func(s *state) { s.Rounds[2].ParentDigest = tx },
		func(s *state) { s.Rounds[2].Digest = tx },
		func(s *state) { s.Rounds[1].Method = "incremental" },
		func(s *state) { s.Rounds[2].Bytes = 0 },
		func(s *state) { s.Storage = "local" },
		func(s *state) { s.DirectTCP = true },
		func(s *state) { s.SourceRuntime.Tree.Count = 2 },
		func(s *state) { s.Group = &group{} },
	} {
		copy := next
		copy.Rounds = append([]layer(nil), next.Rounds...)
		edit(&copy)
		if copy.validTracking() {
			t.Fatal("unsafe pre-dump contract")
		}
	}
}
