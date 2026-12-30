package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/internal/migration"
)

var tx = strings.Repeat("a", 64)
var src = task{"source", strings.Repeat("b", 64), "a", "original", "digest", "10.0.0.1", "redis"}
var dst = task{"replacement", strings.Repeat("c", 64), "b", "candidate", "digest", "10.0.0.2", "redis"}

func fresh() state {
	return state{App: "redis", Kind: "Pod", Namespace: "namespace-uid", SubjectUID: src.UID, Tx: tx, Phase: "Preparing",
		Target: "b", Storage: "none", Source: src, Service: service{"service", "10.1.1.1"}}
}

func transition(t *testing.T, s *state, phase string, edit func(*state)) {
	t.Helper()
	n := *s
	n.Phase = phase
	if edit != nil {
		edit(&n)
	}
	if err := s.advance(n); err != nil {
		t.Fatal(phase, err)
	}
	*s = n
}

func TestCommitEvidence(t *testing.T) {
	s := fresh()
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"initial", "delta"} {
		transition(t, &s, "Copying", func(n *state) { n.Rounds = append(n.Rounds, layer{label, tx, 12}) })
	}
	transition(t, &s, "Reserved", func(n *state) { n.Candidate.Name = dst.Name; n.Candidate.UID = dst.UID })
	transition(t, &s, "SandboxReady", func(n *state) { n.Candidate.ID = dst.ID })
	transition(t, &s, "Prepared", nil)
	transition(t, &s, "Holding", func(n *state) { n.Held = progress{10, strings.Repeat("d", 40)} })
	transition(t, &s, "Freezing", func(n *state) {
		n.Before = witness{RunID: strings.Repeat("e", 40), Count: n.Held.Count, Chain: n.Held.Chain, Hostname: "original"}
	})
	transition(t, &s, "Paused", nil)
	transition(t, &s, "Frozen", func(n *state) { n.Rounds = append(n.Rounds, layer{"final", tx, 7}) })
	transition(t, &s, "Restoring", nil)
	valid := s
	valid.Phase = "Commit"
	valid.Destination = dst
	valid.VerificationGated = true
	valid.After = valid.Before
	for _, change := range []func(*state){
		func(n *state) { n.Destination.UID = "other" }, func(n *state) { n.After.RunID = tx },
		func(n *state) { n.VerificationGated = false }, func(n *state) { n.After.Chain = tx },
		func(n *state) { n.Source.ID = tx }, func(n *state) { n.Phase = "RollingBack" },
		func(n *state) { n.Target = "other" }, func(n *state) { n.After.Count++ },
		func(n *state) { n.Destination.ID = src.ID }, func(n *state) { n.RouteVerified = true },
		func(n *state) { n.Rounds = nil }, func(n *state) { n.SourceRetired = true },
	} {
		bad := valid
		change(&bad)
		if err := s.advance(bad); err == nil {
			t.Fatal("accepted invalid decision", bad)
		}
	}
	if err := s.advance(valid); err != nil {
		t.Fatal(err)
	}
	s = valid
	transition(t, &s, "Publishing", nil)
	transition(t, &s, "Activated", func(n *state) { n.RouteVerified = true; n.Resumed = progress{11, strings.Repeat("f", 40)} })
	bad := s
	bad.Phase = "Committed"
	if err := s.advance(bad); err == nil {
		t.Fatal("unretired source")
	}
	transition(t, &s, "Committed", func(n *state) { n.SourceRetired = true })
	if s.next() != nil {
		t.Fatal("reopened commit")
	}
}

func TestRecoveryBoundaries(t *testing.T) {
	for phase, want := range map[string]string{"Paused": "rollback", "Frozen": "rollback", "EvictionDenied": "rollback",
		"Evicted": "complete-eviction", "StorageStopped": "complete-eviction", "LocalRevoked": "complete-eviction",
		"Commit": "publish", "Committed": "done", "RolledBack": "done"} {
		if got, err := (state{Phase: phase}).recovery(); err != nil || got != want {
			t.Error(phase, got, err)
		}
	}
	for _, phase := range []string{"Freezing", "Evicting", "ReleasingStorage", "RevokingLocal", "StartingStorage",
		"ActivatingLocal", "Restoring", "Publishing", "Activated", "unknown"} {
		s := state{Phase: phase}
		if _, err := s.recovery(); err == nil || slices.Contains(s.next(), "RollingBack") {
			t.Error("ambiguous recovery", phase)
		}
	}
	for mode, first := range map[string]string{"local": "RevokingLocal", "nfs": "ReleasingStorage", "none": "Reserved"} {
		s := state{Storage: mode, Phase: "Evicted"}
		if !slices.Equal(s.next(), []string{first}) {
			t.Fatal(s.next())
		}
	}
}

func TestJournalLockAndReplay(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "authority")
	start := fresh()
	raw, err := json.Marshal(start)
	if err != nil {
		t.Fatal(err)
	}
	record := func() error { return run([]string{"record", dir}, bytes.NewReader(raw), nil) }
	lock, err := migration.LockController(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = record(); err == nil {
		t.Fatal("concurrent owner")
	}
	lock.Close()
	if err = record(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ownership.json")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = record(); err == nil {
		t.Fatal("replayed reservation")
	}
	unchanged, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(b, unchanged) {
		t.Fatal("changed journal on refusal")
	}
	if run([]string{"recover", dir, src.ID}, nil, nil) == nil {
		t.Fatal("foreign recovery")
	}
	if err = os.WriteFile(path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if record() == nil {
		t.Fatal("silently reused damaged journal")
	}
}

func TestPin(t *testing.T) {
	const old = `{"phase":"Preparing","binding":{"uid":"pv"},"rounds":[{"digest":"one"}]}`
	const next = `{"phase":"Copying","binding":{"uid":"pv"},"rounds":[{"digest":"one"},{"digest":"two"}]}`
	if err := pin([]byte(old), []byte(next)); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"pv", "one", "binding", "rounds"} {
		if pin([]byte(old), []byte(strings.Replace(next, field, "wrong", 1))) == nil {
			t.Fatal(field)
		}
	}
}
