package main

import (
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/restoregate"
)

func waitingRestore(t *testing.T) state {
	t.Helper()
	return waitingFor(t, false)
}

func waitingFor(t *testing.T, http bool) state {
	t.Helper()
	s := frozenChoice(t, http, false)
	transition(t, &s, "Restoring", nil)
	if action, err := s.recovery(); err != nil || action != "resolve-restore" {
		t.Fatal(action, err)
	}
	return s
}

func frozenChoice(t *testing.T, http, restart bool) state {
	t.Helper()
	s := importedPod()
	s.Origin.Layout, s.SourceRuntime.Layout, s.LayoutAudited = tx, tx, true
	s.GuardedRestore = true
	dry, live := reservationPair()
	s.PodPreview = dry.PodPreview
	s.PodPreview.RestartPolicy = "Never"
	live.PodReservation.RestartPolicy = "Never"
	live.PodReservation.Reservation.UID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	if http {
		s, _ = templateFixture(t)
		s.Phase, s.Rounds, s.SupervisedRelay = "Preparing", nil, true
		i := s.SourceRuntime.CRI.Identity
		active := cristatus.PodScope{UID: i.UID, ID: i.ID, Sandbox: i.Sandbox, Endpoint: tx, RuntimeVersion: i.RuntimeVersion, State: "active"}
		if restart {
			s.PodPreview.RestartPolicy, live.PodReservation.RestartPolicy = "Always", "Always"
			s.ActivePod = &active
			s.SupervisedRelay = false
		} else {
			s.LiveService = &serviceHandoff{Active: active}
		}
	}
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"initial", "delta"} {
		transition(t, &s, "Copying", func(n *state) { n.Rounds = append(n.Rounds, layer{Layer: label, Digest: tx, Bytes: 11}) })
	}
	transition(t, &s, "Reserved", func(n *state) {
		n.PodReservation = live.PodReservation
		if http {
			n.LiveTemplate = &templateReceipt{Name: live.Candidate.Name, SelectorTerms: 2, SourceVersion: n.PodPreview.Source.Version}
		}
		n.Candidate.Name, n.Candidate.UID = live.Candidate.Name, n.PodReservation.Reservation.UID
	})
	transition(t, &s, "SandboxReady", func(n *state) {
		n.Candidate.ID = dst.ID
		n.WaitingPod = &cristatus.PodScope{UID: n.Candidate.UID, ID: dst.ID, State: "waiting",
			Endpoint: strings.Repeat("8", 64), Sandbox: strings.Repeat("f", 64), RuntimeVersion: n.SourceRuntime.CRI.RuntimeVersion}
	})
	transition(t, &s, "Prepared", nil)
	transition(t, &s, "Holding", func(n *state) {
		n.Held = progress{Count: 12, Chain: strings.Repeat("f", 40)}
		if http && !restart {
			n.Held.ReleaseTx = n.Tx
		}
	})
	transition(t, &s, "Freezing", func(n *state) {
		n.Before = witness{Count: n.Held.Count, Chain: n.Held.Chain, Hostname: n.Origin.Hostname,
			RunID: n.Origin.RunID, ResidentSHA256: n.Origin.ResidentSHA256}
		if http {
			n.Before.FD, n.Before.Offset = n.Origin.HTTP.FD, n.Held.Count
		}
	})
	transition(t, &s, "Paused", func(n *state) { n.FrozenLayout = tx })
	transition(t, &s, "Frozen", func(n *state) {
		n.Rounds = append(n.Rounds, layer{Layer: "final", Digest: strings.Repeat("2", 64), Bytes: 4})
		if restart {
			n.PendingRestore = &restoregate.Observation{Claim: n.restoreClaim(), Digest: n.Rounds[2].Digest, Winner: "pending"}
		}
	})
	return s
}

func markChoice(s *state, action string) {
	s.RestoreDecision = &restoregate.Decision{Claim: restoregate.Claim{Sandbox: s.WaitingPod.Sandbox, ID: s.Candidate.ID,
		SourceUID: s.Source.UID, UID: s.Candidate.UID, Tx: s.Tx, Layout: s.Origin.Layout},
		Digest: s.Rounds[2].Digest, Action: action}
}

func TestExclusiveWithdrawal(t *testing.T) {
	s := waitingRestore(t)
	withdrawn := s
	transition(t, &withdrawn, "RollingBack", func(n *state) {
		markChoice(n, restoregate.Withdraw)
		p := *n.WaitingPod
		p.State = "retired"
		n.WithdrawnPod = &p
	})
	if action, err := withdrawn.recovery(); err != nil || action != "verify-withdrawal" {
		t.Fatal(action, err)
	}
	for i, damage := range []func(*state){
		func(n *state) { n.RestoreDecision = nil; n.WithdrawnPod = nil },
		func(n *state) { n.WithdrawnPod = nil },
		func(n *state) { n.WaitingPod = nil },
		func(n *state) { n.RestoreDecision.Digest = tx },
		func(n *state) { n.RestoreDecision.Claim.Tx = dst.ID },
		func(n *state) { n.RestoreDecision.Claim.SourceUID = dst.UID },
		func(n *state) { n.RestoreDecision.Claim.Sandbox = n.SourceRuntime.CRI.Sandbox },
		func(n *state) { n.RestoreDecision.Action = restoregate.Grant },
		func(n *state) { n.WithdrawnPod.Endpoint = tx },
		func(n *state) { n.WithdrawnPod.State = "waiting" },
		func(n *state) { n.WithdrawnPod.RuntimeVersion = "1.2.3" },
		func(n *state) { n.GuardedRestore = false },
		func(n *state) { n.SourceRetired = true },
		func(n *state) { n.Destination = dst },
		func(n *state) { n.After = n.Before },
		func(n *state) { n.Before.Count++; n.Held.Count++ },
	} {
		n := withdrawn
		d, p := *n.RestoreDecision, *n.WithdrawnPod
		n.RestoreDecision, n.WithdrawnPod = &d, &p
		damage(&n)
		if s.advance(n) == nil {
			t.Fatal("authorized damaged withdrawal", i)
		}
	}
	transition(t, &withdrawn, "RolledBack", func(n *state) {
		n.RouteVerified = true
		n.After = n.Before
		n.Resumed = progress{Count: n.Held.Count + 1, Chain: strings.Repeat("a", 40)}
		n.FinalRoutes = n.SourceRoutes
	})
	if action, err := withdrawn.recovery(); err != nil || action != "done" {
		t.Fatal(action, err)
	}
}

func TestGuardedCommit(t *testing.T) {
	s := waitingRestore(t)
	n := s
	n.Phase = "Commit"
	task := dst
	task.Name, task.Container, task.Node = n.Candidate.Name, n.Source.Container, n.Target
	n.Destination, n.DestinationRuntime = observedCRI(task, n.Candidate.UID, "cmotion", "f")
	n.DestinationRuntime.Layout, n.DestinationSpec = n.Origin.Layout, n.SourceSpec
	n.StoppedLayout = &stoppedLayout{n.Source.UID, n.Candidate.UID, n.Candidate.ID, n.Origin.Layout}
	n.LayoutComparison = &executionComparison{ProcessLayout: "match", ApplicationContinuity: "unverified"}
	n.VerificationGated, n.After = true, n.Before
	if s.advance(n) == nil {
		t.Fatal("commit without grant")
	}
	markChoice(&n, restoregate.Grant)
	if s.advance(n) == nil {
		t.Fatal("grant without running worker")
	}
	active := *s.WaitingPod
	active.State = "active"
	n.StartedPod = &active
	n.StartedPod.Endpoint = tx
	if s.advance(n) == nil {
		t.Fatal("unrelated worker")
	}
	n.StartedPod.Endpoint = s.WaitingPod.Endpoint
	if err := s.advance(n); err != nil {
		t.Fatal(err)
	}
	markChoice(&n, restoregate.Withdraw)
	if s.advance(n) == nil {
		t.Fatal("commit after withdrawal")
	}
	markChoice(&n, restoregate.Grant)
	n.DestinationRuntime.Sandbox = tx
	n.DestinationRuntime.CRI.Sandbox = tx
	if s.advance(n) == nil {
		t.Fatal("commit on another sandbox")
	}
}

func TestGuardedDefaultPolicy(t *testing.T) {
	frozen := frozenChoice(t, true, true)
	if a, e := frozen.recovery(); e != nil || a != "withdraw-frozen" {
		t.Fatal(a, e)
	}
	for _, alter := range []func(*state){
		func(n *state) { n.Held.Count++ }, func(n *state) { n.Before.FD++ },
		func(n *state) { n.Rounds = n.Rounds[:2] }, func(n *state) { n.Rounds[0].Digest = "missing" },
		func(n *state) { n.Rounds[2].Bytes = 0 }, func(n *state) { n.Rounds[1].Layer = "final" },
	} {
		n := frozen
		n.Rounds = append([]layer(nil), frozen.Rounds...)
		alter(&n)
		if _, err := n.recovery(); err == nil {
			t.Fatal("unverified checkpoint or application evidence")
		}
	}
	evict := frozen
	transition(t, &evict, "Evicting", func(n *state) { id := n.PodPreview.Source; n.PodEviction = &id })
	if _, e := evict.recovery(); e == nil {
		t.Fatal("unknown eviction outcome")
	}

	denied := evict
	transition(t, &denied, "EvictionDenied", nil)
	for _, original := range []state{frozen, denied} {
		withdrawal := original
		withdrawal.Phase = "RollingBack"
		if original.advance(withdrawal) == nil {
			t.Fatal("missing withdrawal")
		}
		markChoice(&withdrawal, restoregate.Withdraw)
		p := *withdrawal.WaitingPod
		p.State = "retired"
		withdrawal.WithdrawnPod = &p
		if err := original.advance(withdrawal); err != nil {
			t.Fatal(err)
		}
		if a, e := withdrawal.recovery(); e != nil || a != "verify-withdrawal" {
			t.Fatal(a, e)
		}
	}
	transition(t, &evict, "Evicted", func(n *state) { n.PodEvicted = true })
	if a, e := evict.recovery(); e != nil || a != "complete-eviction" {
		t.Fatal(a, e)
	}
	restoring := evict
	transition(t, &restoring, "Restoring", func(n *state) {
		p := *n.ActivePod
		p.State = "retired"
		n.RetiredPod = &p
		n.SourceRetired = true
	})
	if a, e := restoring.recovery(); e != nil || a != "complete-retired-restore" {
		t.Fatal(a, e)
	}
	for _, s := range []state{evict, restoring} {
		back := s
		back.Phase = "RollingBack"
		markChoice(&back, restoregate.Withdraw)
		p := *back.WaitingPod
		p.State = "retired"
		back.WithdrawnPod = &p
		if s.advance(back) == nil {
			t.Fatal("rollback after accepted eviction")
		}
	}
	for _, alter := range []func(*state){
		func(n *state) { n.PendingRestore = nil },
		func(n *state) { n.PendingRestore.Digest = tx },
		func(n *state) { n.PendingRestore.Winner = restoregate.Grant },
		func(n *state) { n.PendingRestore.Claim.Sandbox = n.SourceRuntime.CRI.Sandbox },
		func(n *state) { n.PendingRestore.Claim.Tx = dst.ID },
		func(n *state) { n.PendingRestore.Claim.SourceUID = dst.UID },
		func(n *state) { n.RetiredPod = nil },
		func(n *state) { n.SourceRetired = false },
		func(n *state) { n.PodEvicted = false },
		func(n *state) { n.WaitingPod = nil },
		func(n *state) { n.SupervisedRelay = true },
	} {
		n := restoring
		record := *n.PendingRestore
		n.PendingRestore = &record
		alter(&n)
		if _, e := n.recovery(); e == nil || evict.advance(n) == nil {
			t.Fatal("unsafe forward recovery")
		}
	}
}
