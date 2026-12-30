package main

import (
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

func TestDatabaseRecoveryEvidence(t *testing.T) {
	a := progress{Count: 20, Chain: strings.Repeat("a", 40), DatabaseToken: strings.Repeat("b", 40)}
	b := progress{Count: 21, Chain: strings.Repeat("c", 40), DatabaseToken: a.DatabaseToken}
	image := strings.Repeat("f", 64)
	s := state{Source: task{Container: "postgres"}, App: "store", Kind: "StatefulSet", Storage: "csi",
		SourceRuntime: process{Tree: tasktree.Receipt{Count: 7, Digest: image}}, TreeProbeBefore: a, TreeProbeAfter: b}
	if !s.initialDatabase() {
		t.Fatal("valid SQL check rejected")
	}
	local := s
	local.App, local.Kind, local.Storage = "solo", "Pod", "local"
	if !local.initialDatabase() {
		t.Fatal("local database profile rejected")
	}
	local.Kind = "StatefulSet"
	if local.initialDatabase() {
		t.Fatal("local ordinal cannot move to a different PVC")
	}
	for _, change := range []func(*state){
		func(n *state) { n.Storage = "nfs" },
		func(n *state) { n.Kind = "Pod" },
		func(n *state) { n.SourceRuntime.Tree.Count-- },
		func(n *state) { n.TreeProbeAfter.DatabaseToken = "" },
		func(n *state) { n.TreeProbeAfter.Count++ },
		func(n *state) { n.FrozenDatabase = image },
	} {
		n := s
		change(&n)
		if n.initialDatabase() {
			t.Fatal("unqualified database")
		}
	}
	for _, step := range []struct {
		phase           string
		record, corrupt func(*state)
	}{
		{"Holding", func(n *state) { n.Held = b }, func(n *state) { n.Held.DatabaseToken = "different" }},
		{"Freezing", func(n *state) {
			n.Before = witness{AppPID: 9, BackendPID: 19, PostmasterUS: 123, RunID: b.DatabaseToken, FD: 9, Offset: 3}
		},
			func(n *state) { n.Before.BackendPID = 9 }},
		{"Frozen", func(n *state) { n.FrozenDatabase = image }, func(n *state) { n.FrozenDatabase = "" }},
		{"Restoring", func(n *state) { n.AttachedDatabase = image }, func(n *state) { n.AttachedDatabase = strings.Repeat("d", 64) }},
		{"Commit", func(n *state) { n.After = n.Before }, func(n *state) { n.After.PostmasterUS++ }},
		{"Activated", func(n *state) { n.Resumed = b }, func(n *state) { n.Resumed.DatabaseToken = "" }},
	} {
		n := s
		n.Phase = step.phase
		step.record(&n)
		if !s.checkDatabase(n) {
			t.Fatal("missing valid receipt", n.Phase)
		}
		invalid := n
		step.corrupt(&invalid)
		if s.checkDatabase(invalid) {
			t.Fatal("accepted inconsistent database evidence", n.Phase)
		}
		s = n
	}
}

func TestDatabaseReceiptAncestry(t *testing.T) {
	s := fresh()
	s.Source.Container = "postgres"
	s.Storage = "local"
	for i, name := range []string{"initial", "delta", "final"} {
		s.Rounds = append(s.Rounds, layer{Layer: name})
		var d diskCopy
		r := &d.Receipt
		r.Tx, r.Round, r.Root, r.Entries, r.Size, r.Bytes = s.Tx, name, strings.Repeat(string(rune('a'+i)), 64), 1500, 32000000, 17
		if i > 0 {
			r.Base = s.DiskCopies[i-1].Receipt.Root
		}
		s.DiskCopies = append(s.DiskCopies, d)
		if !s.localReceipt(i) {
			t.Fatal("verified block ancestor rejected")
		}
		for _, change := range []func(*diskCopy){
			func(q *diskCopy) { q.Receipt.Base = strings.Repeat("d", 64) },
			func(q *diskCopy) { q.Receipt.Root = "bad" },
			func(q *diskCopy) { q.Receipt.Entries = 0 },
			func(q *diskCopy) { q.Receipt.Size = 1 },
			func(q *diskCopy) { q.Receipt.Bytes = -1 },
			func(q *diskCopy) { q.Receipt.Round = "other" },
		} {
			change(&s.DiskCopies[i])
			if s.localReceipt(i) {
				t.Fatal("bad storage receipt accepted")
			}
			s.DiskCopies[i] = d
		}
	}
}
