package main

import (
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

func TestChildContinuation(t *testing.T) {
	s := fresh()
	s.SourceRuntime = process{QoS: "Burstable", Sandbox: strings.Repeat("a", 64), PID: 11, Tree: tasktree.Receipt{Count: 2, Digest: strings.Repeat("d", 64)}}
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	first := s
	first.Phase = "Freezing"
	if s.checkTree(first) {
		t.Fatal("missing child PID")
	}
	first.Before.AppPID = 2
	if !s.checkTree(first) {
		t.Fatal("missing child evidence")
	}
	commit := first
	commit.Phase = "Commit"
	commit.After = first.Before
	commit.DestinationRuntime = process{QoS: "Burstable", Sandbox: strings.Repeat("b", 64), PID: 14, Tree: first.SourceRuntime.Tree}
	if !first.checkTree(commit) {
		t.Fatal("valid tree blocked")
	}
	for _, change := range []func(*state){
		func(n *state) { n.SourceRuntime.Tree = tasktree.Receipt{} },
		func(n *state) { n.DestinationRuntime.Tree.Digest = strings.Repeat("c", 64) },
		func(n *state) { n.DestinationRuntime.Tree.Count = 3 },
		func(n *state) { n.DestinationRuntime.Sandbox = n.SourceRuntime.Sandbox },
		func(n *state) { n.After.AppPID = 3 },
		func(n *state) { n.Phase = "RolledBack" },
	} {
		n := commit
		change(&n)
		if first.checkTree(n) {
			t.Fatal("bad tree or PID accepted", n.DestinationRuntime)
		}
	}
	rollback := first
	rollback.After = first.Before
	rollback.Phase = "RolledBack"
	if !first.checkTree(rollback) {
		t.Fatal("valid rollback rejected")
	}
}
