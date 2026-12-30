package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

func localStart() state {
	s := fresh()
	s.Storage, s.App, s.LocalRoot = "local", "solo", strings.Repeat("1", 64)
	s.ClaimState = stableFixture("local")
	s.Binding = json.RawMessage(`{"a":{"pv":"disk-a","claim":"claim-a"},"b":{"pv":"disk-b","claim":"claim-b"}}`)
	return s
}

func diskPass(t *testing.T, s *state, round string) {
	t.Helper()
	var d diskCopy
	data := []byte(`{"receipt":{"Tx":"` + s.Tx + `","Round":"` + round + `","Tree":{"Files":[]},"Bytes":5}}`)
	if err := json.Unmarshal(data, &d); err != nil {
		t.Fatal(err)
	}
	s.Rounds = append(s.Rounds, layer{Layer: round, Digest: tx, Bytes: 7})
	s.DiskCopies = append(s.DiskCopies, d)
}

func localEviction(t *testing.T) state {
	t.Helper()
	s := localStart()
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, r := range []string{"initial", "delta"} {
		transition(t, &s, "Copying", func(n *state) { diskPass(t, n, r) })
	}
	transition(t, &s, "Prepared", func(n *state) { n.Pending = &reservation{dst.UID, dst.Node, dst.Name} })
	transition(t, &s, "Holding", func(n *state) { n.Held = progress{Count: 7, Chain: strings.Repeat("d", 40)} })
	transition(t, &s, "Freezing", func(n *state) {
		n.Before = witness{RunID: strings.Repeat("e", 40), Count: n.Held.Count, Chain: n.Held.Chain, Hostname: "original", FD: 9, Offset: 3, StorageSHA256: tx}
	})
	transition(t, &s, "Paused", nil)
	transition(t, &s, "Frozen", func(n *state) {
		diskPass(t, n, "final")
		digest := n.DiskCopies[2].digest
		n.LocalBefore = &localproof.Pair{
			Source: localproof.Observation{Identity: n.LocalRoot, Receipt: digest, Location: "active"},
			Target: localproof.Observation{Identity: strings.Repeat("2", 64), Receipt: digest, Location: "final"}}
	})
	transition(t, &s, "Evicting", nil)
	transition(t, &s, "Evicted", nil)
	return s
}

func TestLocalInspectionBeforeAndAfterEachRename(t *testing.T) {
	for _, interruption := range []string{"none", "before-retire", "after-retire", "before-publish", "after-publish"} {
		t.Run(interruption, func(t *testing.T) {
			s := localEviction(t)
			before := *s.LocalBefore
			retired := before.At("retired", "final")
			published := before.At("retired", "active")
			transition(t, &s, "RevokingLocal", func(n *state) { n.SourceRetired = true })
			if op, err := s.recovery(); err != nil || op != "inspect-local" {
				t.Fatal(op, err)
			}
			transition(t, &s, "LocalRevoked", func(n *state) {
				n.LocalRevoked = &retired
				switch interruption {
				case "before-retire":
					n.RetireInspection = &before
				case "after-retire":
					n.RetireInspection = &retired
				}
			})
			transition(t, &s, "ActivatingLocal", nil)
			if op, err := s.recovery(); err != nil || op != "inspect-local" {
				t.Fatal(op, err)
			}
			transition(t, &s, "ReleasedStorage", func(n *state) {
				n.StorageFenced = true
				n.LocalActivated = &published
				switch interruption {
				case "before-publish":
					n.PublishInspection = &retired
				case "after-publish":
					n.PublishInspection = &published
				}
			})
			bad := s
			bad.Phase = "Reserved"
			bad.Candidate.Name, bad.Candidate.UID = dst.Name, "unrelated"
			if s.advance(bad) == nil {
				t.Fatal("changed candidate reached scheduling")
			}
			transition(t, &s, "Reserved", func(n *state) { n.Candidate.UID, n.Candidate.Name = dst.UID, dst.Name })
		})
	}
}

func TestLocalRefusesAmbiguousState(t *testing.T) {
	s := localEviction(t)
	transition(t, &s, "RevokingLocal", func(n *state) { n.SourceRetired = true })
	retired := s.LocalBefore.At("retired", "final")
	active := s.LocalBefore.At("retired", "active")
	for _, edit := range []func(*state){
		func(n *state) { n.LocalRoot = tx }, func(n *state) { n.Pending = nil },
		func(n *state) { n.LocalBefore = nil }, func(n *state) { n.SourceRetired = false },
		func(n *state) { n.Candidate.ID = tx }, func(n *state) { n.StorageFenced = true },
		func(n *state) { n.Binding = nil }, func(n *state) { n.DiskCopies = n.DiskCopies[:2] },
		func(n *state) { n.Rounds = n.Rounds[:1] }, func(n *state) { n.LocalActivated = &active },
	} {
		bad := s
		edit(&bad)
		if action, err := bad.recovery(); err == nil {
			t.Fatal("inspected unsafe source", action)
		}
	}
	bad := s
	bad.Phase = "LocalRevoked"
	bad.LocalRevoked, bad.RetireInspection = &retired, &active
	if s.advance(bad) == nil {
		t.Fatal("early activation")
	}
	transition(t, &s, "LocalRevoked", func(n *state) { n.LocalRevoked = &retired })
	transition(t, &s, "ActivatingLocal", nil)
	for _, edit := range []func(*state){
		func(n *state) { n.LocalActivated = nil }, func(n *state) { n.StorageFenced = false },
		func(n *state) { n.PublishInspection = s.LocalBefore }, func(n *state) { n.LocalRevoked = nil },
		func(n *state) { n.Pending = &reservation{"foreign", dst.Node, dst.Name} },
		func(n *state) { n.LocalActivated.Target.Identity = tx },
		func(n *state) { n.LocalActivated.Source.Receipt = tx },
		func(n *state) { n.LocalActivated.Source.Location = "active" },
	} {
		published := active
		bad := s
		bad.Phase, bad.StorageFenced, bad.LocalActivated = "ReleasedStorage", true, &published
		edit(&bad)
		if s.advance(bad) == nil {
			t.Fatal("bad publication accepted")
		}
	}
}

func TestLocalReservationAndRootJoin(t *testing.T) {
	initial := localStart()
	for _, edit := range []func(*state){
		func(s *state) { s.LocalRoot = "" }, func(s *state) { s.Binding = json.RawMessage(`{}`) },
		func(s *state) { s.Pending = &reservation{} },
		func(s *state) {
			s.Binding = json.RawMessage(`{"a":{"pv":"same","claim":"1"},"b":{"pv":"same","claim":"2"}}`)
		},
		func(s *state) { s.LocalBefore = &localproof.Pair{} },
	} {
		s := initial
		edit(&s)
		if s.start() == nil {
			t.Fatal("invalid initial ownership")
		}
	}
	if s := fresh(); !s.initialLocal() {
		t.Fatal("storage-free workflow changed")
	}
}

func TestLocalAOFBoundaries(t *testing.T) {
	s := localStart()
	s.DirtyPages = true
	s.SourceRuntime.SystemdCgroup = true
	s.DirectCRI = true
	s.MountScope = &mountScope{}
	s.Profile.LocalPV = "cmotion-" + s.Source.Node
	if !s.validTracking() {
		t.Fatal("rejected local tracked mode")
	}
	mark := func(n int64) progress { return progress{Count: n, Chain: strings.Repeat("f", 40)} }
	for i, label := range []string{"initial", "delta", "final"} {
		n := int64(10 + i*5)
		s.Rounds = append(s.Rounds, layer{Layer: label, TrafficBefore: mark(n), TrafficDisk: mark(n + 2), TrafficAfter: mark(n + 4)})
		var d diskCopy
		end := localproof.AOFEnd{Count: n, Chain: mark(n).Chain}
		d.Receipt.Tx, d.Receipt.Round, d.Receipt.End = s.Tx, label, end
		d.Receipt.Tree.Files[1].Size = end.Size()
		d.Receipt.Tree.Files[2].Size = 102
		d.Receipt.Bytes = 625
		if i == 0 {
			d.Receipt.Bytes = end.Size() + 102
		}
		if i == 2 {
			s.Held = mark(n)
			s.Before.Offset = int64(end.Size())
		}
		s.DiskCopies = append(s.DiskCopies, d)
		if !s.localReceipt(i) {
			t.Fatal("rejected matching prefix", i)
		}
		s.DiskCopies[i].Receipt.End.Count++
		if s.localReceipt(i) {
			t.Fatal("accepted unacknowledged data")
		}
		s.DiskCopies[i] = d
		s.DiskCopies[i].Receipt.Bytes++
		if s.localReceipt(i) {
			t.Fatal("unaccounted bytes")
		}
		s.DiskCopies[i] = d
	}
	s.Before.Offset--
	if s.localReceipt(2) {
		t.Fatal("final FD offset mismatch")
	}
	s.Rounds[1].TrafficDisk = s.Rounds[1].TrafficBefore
	if s.localReceipt(1) {
		t.Fatal("no writes during live copy")
	}
}
