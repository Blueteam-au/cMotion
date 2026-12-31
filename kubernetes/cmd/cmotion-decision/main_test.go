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
var src = task{"source", strings.Repeat("b", 64), "a", "original", "digest", "10.0.0.1", "redis", "Burstable"}
var dst = task{"replacement", strings.Repeat("c", 64), "b", "candidate", "digest", "10.0.0.2", "redis", "Burstable"}

func fresh() state {
	return state{App: "redis", Kind: "Pod", Namespace: "namespace-uid", SubjectUID: src.UID, Tx: tx, Phase: "Preparing",
		Target: "b", Storage: "none", Source: src, SourceRuntime: process{QoS: src.QoS}, Service: service{"service", "10.1.1.1"}}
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
		transition(t, &s, "Copying", func(n *state) { n.Rounds = append(n.Rounds, layer{Layer: label, Digest: tx, Bytes: 12}) })
	}
	transition(t, &s, "Reserved", func(n *state) { n.Candidate.Name = dst.Name; n.Candidate.UID = dst.UID })
	transition(t, &s, "SandboxReady", func(n *state) { n.Candidate.ID = dst.ID })
	transition(t, &s, "Prepared", nil)
	transition(t, &s, "Holding", func(n *state) { n.Held = progress{Count: 10, Chain: strings.Repeat("d", 40)} })
	transition(t, &s, "Freezing", func(n *state) {
		n.Before = witness{RunID: strings.Repeat("e", 40), Count: n.Held.Count, Chain: n.Held.Chain, Hostname: "original"}
	})
	transition(t, &s, "Paused", nil)
	transition(t, &s, "Frozen", func(n *state) { n.Rounds = append(n.Rounds, layer{Layer: "final", Digest: tx, Bytes: 7}) })
	transition(t, &s, "Restoring", nil)
	if action, err := s.recovery(); err != nil || action != "inspect-restore" || !slices.Equal(s.next(), []string{"Commit"}) {
		t.Fatal("unconfirmed runtime must only be inspected", action, err)
	}
	for _, change := range []func(*state){
		func(n *state) { n.SourceRetired = true }, func(n *state) { n.Candidate.ID = src.ID },
		func(n *state) { n.Candidate.UID = src.UID }, func(n *state) { n.Rounds = n.Rounds[:2] },
		func(n *state) { n.Before.Count++ }, func(n *state) { n.Destination = dst }, func(n *state) { n.Before.MemorySHA256 = tx },
		func(n *state) { n.RouteVerified = true }, func(n *state) { n.DirectTCP = true },
		func(n *state) { n.Group = &group{} }, func(n *state) { n.Kind = "Deployment" },
		func(n *state) { n.Kind, n.Storage, n.SourceRetired, n.StorageFenced = "StatefulSet", "csi", true, true },
	} {
		bad := s
		change(&bad)
		if _, err := bad.recovery(); err == nil {
			t.Fatal("unsafe recovery of incomplete restore")
		}
	}
	valid := s
	valid.Phase = "Commit"
	valid.Destination = dst
	valid.DestinationRuntime.QoS = dst.QoS
	valid.VerificationGated = true
	valid.After = valid.Before
	for _, change := range []func(*state){
		func(n *state) { n.Destination.UID = "other" }, func(n *state) { n.After.RunID = tx },
		func(n *state) { n.Destination.QoS = "Guaranteed" }, func(n *state) { n.DestinationRuntime.QoS = "" },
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
	transition(t, &s, "Activated", func(n *state) {
		n.RouteVerified = true
		n.Resumed = progress{Count: 11, Chain: strings.Repeat("f", 40)}
	})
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
		"Evicted": "complete-eviction", "StorageStopped": "complete-eviction",
		"Commit": "publish", "Committed": "done", "RolledBack": "done"} {
		if got, err := (state{Phase: phase, Storage: "none"}).recovery(); err != nil || got != want {
			t.Error(phase, got, err)
		}
	}
	for _, phase := range []string{"Freezing", "Evicting", "ReleasingStorage", "RevokingLocal", "LocalRevoked", "StartingStorage",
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

func TestSessionService(t *testing.T) {
	s := fresh()
	s.DirectTCP = true
	s.SessionService = sessionService{"svc", "10.43.8.9", "slice", "probe", "10.42.0.4", "containerd://" + tx}
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*state){
		func(x *state) { x.DirectTCP = false },
		func(x *state) { x.SessionService.UID = x.Service.UID },
		func(x *state) { x.SessionService.SliceUID = "" },
		func(x *state) { x.SessionService.IP = "10.42.8.9" },
		func(x *state) { x.SessionService.ClientUID = "" },
		func(x *state) { x.SessionService.ClientID = "containerd://bad" },
		func(x *state) { x.SessionService.ClientIP = "10.42.1.7" },
	} {
		bad := s
		change(&bad)
		if err := bad.start(); err == nil {
			t.Fatal("invalid Service accepted", bad)
		}
	}
	n := s
	n.Phase = "Holding"
	n.Held = progress{Count: 7, DirectProbes: 7, DirectID: 5, DirectName: "cmotion-" + strings.Repeat("f", 32),
		DirectAddr: "10.42.0.4:2393", DirectTarget: "10.43.8.9:6379"}
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	s = n
	n.Phase = "Freezing"
	n.Before.SocketFD, n.Before.SocketPeer = 9, n.Held.DirectAddr
	n.Before.Session = n.Held.socketDigest("10.42.250.21:6379", 9)
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*state){
		func(x *state) { x.Before.SocketFD++ },
		func(x *state) { x.Before.SocketPeer = "10.42.1.1:4444" },
		func(x *state) { x.Before.Session = x.Held.socketDigest("10.80.2.21:6379", 9) },
		func(x *state) { x.SessionService.ClientUID = "replaced" },
	} {
		bad := n
		change(&bad)
		if err := s.checkSession(bad); err == nil {
			t.Fatal("accepted changed Service socket", bad)
		}
	}
	s = n
	n.Phase, n.SessionFenced = "Commit", true
	if s.checkSession(n) == nil {
		t.Fatal("no pending request")
	}
	pending := n.Held
	n.SocketPending = &pending
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	s = n
	n.Phase, n.SessionRouted = "Activated", true
	n.Resumed = n.Held
	n.Resumed.Count++
	n.Resumed.DirectProbes++
	if s.checkSession(n) == nil {
		t.Fatal("missing receipt")
	}
	n.Resumed.SocketWrites, n.Resumed.SocketWriteUS = 1, 34782
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
}

func TestSessionGuard(t *testing.T) {
	s := fresh()
	s.DirectTCP = true
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	n := s
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	n.Phase = "Holding"
	if s.checkSession(n) == nil {
		t.Fatal("missing live session")
	}
	n.Held = progress{Count: 7, DirectName: "cmotion-" + strings.Repeat("b", 32), DirectID: 4, DirectAddr: "10.80.0.1:4567", DirectProbes: 7, DirectTarget: "10.80.2.21:6379"}
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	s = n
	n.Phase = "Freezing"
	if s.checkSession(n) == nil {
		t.Fatal("missing accepted socket")
	}
	n.Before.SocketPeer, n.Before.SocketFD = n.Held.DirectAddr, 9
	n.Before.Session = n.Held.socketDigest("10.80.2.21:6379", 9)
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	s = n
	n.Phase = "Commit"
	if s.checkSession(n) == nil {
		t.Fatal("missing route fence")
	}
	n.SessionFenced = true
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	s = n
	n.Phase = "Activated"
	n.Resumed = n.Held
	n.Resumed.DirectProbes++
	n.Resumed.Count++
	n.SessionRouted = true
	if err := s.checkSession(n); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*state){
		func(x *state) { x.Resumed.DirectID++ }, func(x *state) { x.Resumed.DirectAddr = "different" },
		func(x *state) { x.Resumed.DirectName = "changed" }, func(x *state) { x.Resumed.DirectProbes-- },
		func(x *state) { x.Resumed.DirectTarget = "changed" }, func(x *state) { x.SessionService.IP = "10.43.8.9" },
		func(x *state) { x.SessionRouted = false }, func(x *state) { x.SessionFenced = false }, func(x *state) { x.DirectTCP = false },
	} {
		bad := n
		edit(&bad)
		if s.checkSession(bad) == nil {
			t.Fatal("accepted unconfirmed direct client")
		}
	}
}
