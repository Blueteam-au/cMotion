package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	generation = "fedcba9876543210fedcba9876543210"
	requestUID = "1b0f9888-b23e-4de2-825d-1dfd63c7a872"
)

// Use an in-memory API boundary to inject lost acknowledgements and races.
// The actual kubectl and API server are exercised by the integration test.
type resources struct {
	workload              Workload
	request               Migration
	failClaim, loseResult bool
	changeRegistration    bool
	writes                int
}

func (r *resources) Workloads(context.Context) ([]Workload, error) {
	return []Workload{r.workload}, nil
}
func (r *resources) Migrations(context.Context) ([]Migration, error) {
	return []Migration{r.request}, nil
}
func (r *resources) Publish(_ context.Context, w Workload, next WorkloadStatus) (Workload, error) {
	if w.Metadata.Version != r.workload.Metadata.Version {
		return Workload{}, errors.New("conflict")
	}
	r.workload.Status = next
	r.workload.Metadata.Version += "1"
	r.writes++
	return r.workload, nil
}
func (r *resources) SetStatus(_ context.Context, m Migration, next Status) (Migration, error) {
	if r.failClaim || m.Metadata.Version != r.request.Metadata.Version || m.Metadata.UID != r.request.Metadata.UID {
		return Migration{}, errors.New("conflict")
	}
	if r.loseResult && next.Phase != "Running" {
		return Migration{}, errors.New("API offline")
	}
	r.request.Status = &next
	r.request.Metadata.Version += "1"
	if next.Reason == "Claimed" && r.changeRegistration {
		r.workload.Spec.Nodes = []string{"a", "c"}
		r.workload.Metadata.Generation++
		r.workload.Metadata.Version += "1"
	}
	r.writes++
	return r.request, nil
}

type host struct {
	api     *resources
	state   State
	receipt *Job
	run     func(Migration, string) error
	calls   int
}

func (h *host) State() (State, error)        { return h.state, nil }
func (h *host) Receipt(string) (*Job, error) { return h.receipt, nil }
func (h *host) Execute(m Migration, id string) error {
	h.calls++
	if h.api.request.Status == nil || h.api.request.Status.Phase != "Running" || h.api.request.Status.TransactionID != id {
		panic("started before the API confirmed the claim")
	}
	if h.run != nil {
		return h.run(m, id)
	}
	if m.Spec.Action == "Check" {
		return nil
	}
	h.state.Owners["demo"] = Owner{Node: "b", Generation: id}
	h.receipt = &Job{ID: id, Workload: "demo", Phase: "committed", From: Owner{"a", generation}, To: Owner{"b", id}, Ended: time.Now(), DurationMS: map[string]int64{"holdToActivate": 481}}
	h.state.Last = h.receipt
	return nil
}

func fixture() (*Operator, *resources, *host) {
	now := time.Now().UTC()
	api := &resources{
		workload: Workload{Metadata: Metadata{Name: "demo", UID: "demo-uid", Generation: 1, Version: "1"}, Spec: WorkloadSpec{Nodes: []string{"a", "b"}}},
		request: Migration{Metadata: Metadata{Name: "demo-1", UID: requestUID, Version: "2", Generation: 1, Created: &now},
			Spec: Spec{Action: "Move", Workload: "demo", Source: "a", SourceGeneration: generation, Target: "b"}},
	}
	h := &host{api: api, state: State{Owners: map[string]Owner{"demo": {"a", generation}}}}
	return &Operator{API: api, Controller: h, Allowed: []string{"demo"}}, api, h
}

func TestMoveClaimAndReceipt(t *testing.T) {
	op, api, h := fixture()
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := api.request.Status
	if got == nil || got.Phase != "Succeeded" || got.TransactionID == "" || got.PauseMS == nil || *got.PauseMS != 481 || got.ObservedGeneration != 1 {
		t.Fatalf("missing verified receipt: %+v", got)
	}
	if api.workload.Status.Owner != "b" || api.workload.Status.OwnerGeneration != got.TransactionID {
		t.Fatalf("stale owner: %+v", api.workload.Status)
	}
	before := api.writes
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.calls != 1 || api.writes != before {
		t.Fatal("replayed a terminal object or churned status")
	}
}

func TestMoveConfirmsRegistrationAfterClaim(t *testing.T) {
	op, api, h := fixture()
	api.changeRegistration = true
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if h.calls != 0 || api.request.Status == nil || api.request.Status.Reason != "RegistrationNotConfirmed" {
		t.Fatalf("ran after the registration changed: calls=%d status=%+v", h.calls, api.request.Status)
	}
}

func TestBusyOnlyWhileClaimedMoveExecutes(t *testing.T) {
	op, api, h := fixture()
	var during WorkloadStatus
	h.run = func(m Migration, id string) error {
		during = api.workload.Status
		return errors.New("host refused before pre-copy")
	}
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if during.Phase != "Busy" || during.Owner != "a" || during.OwnerGeneration != generation ||
		api.workload.Status.Phase != "Owned" || api.request.Status.Reason != "MoveFailed" {
		t.Fatalf("before=%+v after=%+v result=%+v", during, api.workload.Status, api.request.Status)
	}
}

func TestCommandErrorDoesNotOverrideMismatchedEvidence(t *testing.T) {
	op, api, h := fixture()
	h.run = func(m Migration, id string) error {
		h.state.Last = &Job{ID: id, Workload: "other", Phase: "committed"}
		return errors.New("lost response")
	}
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if api.request.Status.Phase != "Unknown" {
		t.Fatalf("mismatched receipt treated as final: %+v", api.request.Status)
	}
}

func TestLateReceiptAfterRestartIsNotReplayed(t *testing.T) {
	op, api, h := fixture()
	id := api.request.transactionID()
	api.request.Status = &Status{ObservedGeneration: 1, Phase: "Running", Reason: "Claimed", TransactionID: id}
	if err := op.Sync(t.Context()); err != nil || api.request.Status.Phase != "Unknown" {
		t.Fatalf("premature decision: %+v %v", api.request.Status, err)
	}
	// The command survived the operator, but had not yet saved its first
	// journal entry when the replacement operator took its snapshot.
	h.state.Last = &Job{ID: id, Workload: "demo", Phase: "committed", From: Owner{"a", generation}, To: Owner{"b", id}}
	h.state.Last.Ended = time.Now()
	h.state.Owners["demo"] = h.state.Last.To
	if err := op.Sync(t.Context()); err != nil || h.calls != 0 || api.request.Status.Phase != "Succeeded" {
		t.Fatalf("late receipt: calls=%d status=%+v err=%v", h.calls, api.request.Status, err)
	}
}

func TestMissingEndTimeOrWrongClaimCannotConfirmACommit(t *testing.T) {
	for _, scenario := range []string{"incomplete", "wrong claim"} {
		t.Run(scenario, func(t *testing.T) {
			op, api, h := fixture()
			id := api.request.transactionID()
			api.request.Status = &Status{ObservedGeneration: 1, Phase: "Running", Reason: "Claimed", TransactionID: id}
			h.state.Last = &Job{ID: id, Workload: "demo", Phase: "committed", From: Owner{"a", generation}, To: Owner{"b", id}}
			if scenario == "wrong claim" {
				api.request.Status.TransactionID = generation
				h.state.Last.Ended = time.Now()
			}
			for range 2 {
				if err := op.Sync(t.Context()); err != nil || api.request.Status.Phase != "Unknown" || h.calls != 0 {
					t.Fatalf("confirmed an invalid result: %+v %v", api.request.Status, err)
				}
			}
		})
	}
}

func TestCheckLeavesOwnerAlone(t *testing.T) {
	op, api, h := fixture()
	api.request.Spec.Action = "Check"
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	s := api.request.Status
	if s == nil || s.Phase != "Succeeded" || s.PauseMS != nil || s.TransactionID != "" || api.workload.Status.Owner != "a" || h.calls != 1 {
		t.Fatalf("%+v", s)
	}
}

func TestRefuseBeforeCallingHost(t *testing.T) {
	now := time.Now()
	old := now.Add(-time.Hour)
	for _, test := range []struct {
		reason string
		edit   func(*Operator, *resources, *host)
	}{
		{"NotAllowed", func(op *Operator, _ *resources, _ *host) { op.Allowed = nil }},
		{"NotAllowed", func(_ *Operator, api *resources, _ *host) { api.workload.Spec.Nodes = []string{"a", "c"} }},
		{"NotAllowed", func(_ *Operator, api *resources, _ *host) { api.workload.Metadata.Deleted = &now }},
		{"InvalidRequest", func(_ *Operator, api *resources, _ *host) { api.request.Spec.Action = "Recover" }},
		{"InvalidRequest", func(_ *Operator, api *resources, _ *host) { api.request.Spec.Profile = "--config" }},
		{"InvalidRequest", func(_ *Operator, api *resources, _ *host) { api.request.Spec.Target = "--help" }},
		{"InvalidRequest", func(_ *Operator, api *resources, _ *host) { api.request.Spec.MaxPauseMS = 1000 }},
		{"InvalidRequest", func(_ *Operator, api *resources, _ *host) { api.request.Spec.Target = "a" }},
		{"InvalidRequest", func(_ *Operator, api *resources, _ *host) { api.request.Spec.Workload = "../demo" }},
		{"InvalidRequest", func(_ *Operator, api *resources, _ *host) { api.request.Metadata.Generation = 2 }},
		{"Expired", func(_ *Operator, api *resources, _ *host) { api.request.Metadata.Created = &old }},
		{"OwnerChanged", func(_ *Operator, api *resources, _ *host) {
			api.request.Spec.SourceGeneration = strings.Repeat("0", 32)
		}},
		{"NotRunning", func(_ *Operator, _ *resources, h *host) { h.state.Stopped = map[string]bool{"demo": true} }},
	} {
		t.Run(test.reason, func(t *testing.T) {
			op, api, h := fixture()
			test.edit(op, api, h)
			if err := op.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if h.calls != 0 || api.request.Status == nil || api.request.Status.Phase != "Failed" || api.request.Status.Reason != test.reason {
				t.Fatalf("calls=%d status=%+v", h.calls, api.request.Status)
			}
		})
	}
}

func TestNoActionWithoutClaim(t *testing.T) {
	for _, scenario := range []string{"conflict", "deleted", "busy", "already claimed"} {
		t.Run(scenario, func(t *testing.T) {
			op, api, h := fixture()
			switch scenario {
			case "conflict":
				api.failClaim = true
			case "deleted":
				now := time.Now()
				api.request.Metadata.Deleted = &now
			case "busy":
				h.state.Active = &Job{Workload: "demo", Phase: "committing"}
			case "already claimed":
				api.request.Status = &Status{Phase: "Running"}
			}
			err := op.Sync(t.Context())
			if scenario == "conflict" && err == nil {
				t.Fatal("lost claim should surface a conflict")
			}
			if h.calls != 0 {
				t.Fatal("started an unclaimed migration")
			}
		})
	}
}

func TestLostStatusWriteResolvesByExactReceipt(t *testing.T) {
	for _, result := range []string{"committed", "rolled-back", "unrelated", "missing", "wrong target", "cold"} {
		t.Run(result, func(t *testing.T) {
			op, api, h := fixture()
			api.loseResult = true
			if err := op.Sync(t.Context()); err == nil {
				t.Fatal("expected lost status update")
			}
			api.loseResult = false
			h.state.Last = &Job{ID: "different", Phase: "committed"}
			switch result {
			case "rolled-back":
				h.receipt.Phase = result
			case "unrelated":
				h.receipt.ID = strings.Repeat("a", 32)
			case "missing":
				h.receipt = nil
			case "wrong target":
				h.receipt.To.Node = "c"
			case "cold":
				h.receipt.ColdRecovery = true
			}
			restarted := &Operator{API: api, Controller: h, Allowed: []string{"demo"}}
			if err := restarted.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if h.calls != 1 {
				t.Fatal("replayed a move after losing status")
			}
			want := map[string]string{"committed": "Succeeded", "rolled-back": "Failed", "cold": "Failed"}[result]
			if want == "" {
				want = "Unknown"
			}
			if s := api.request.Status; s.Phase != want {
				t.Fatalf("got %+v want %s", s, want)
			}
		})
	}
}

func TestRecoveryFollowsActiveJob(t *testing.T) {
	op, api, h := fixture()
	h.run = func(m Migration, id string) error {
		h.state.Active = &Job{ID: id, Workload: "demo", Phase: "committing", From: Owner{"a", generation}, To: Owner{"b", id}}
		h.state.Owners["demo"] = h.state.Active.To
		return fmt.Errorf("private details must stay local")
	}
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s := api.request.Status; s.Phase != "RecoveryRequired" || strings.Contains(s.Reason, "private") {
		t.Fatalf("got %+v", s)
	}
	h.state.Last = h.state.Active
	h.state.Last.Phase = "committed"
	h.state.Last.Ended = time.Now()
	h.state.Active = nil
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if api.request.Status.Phase != "Succeeded" || h.calls != 1 {
		t.Fatalf("%+v", api.request.Status)
	}
}

func TestGuardRecoveryReportsTheDurableDecision(t *testing.T) {
	op, api, h := fixture()
	h.run = func(m Migration, id string) error {
		j := &Job{ID: id, Workload: "demo", Phase: "restoring", From: Owner{"a", generation}, To: Owner{"b", id}}
		j.Policy.AutoRecover = true
		h.state.Active = j
		return errors.New("interrupted")
	}
	if err := op.Sync(t.Context()); err != nil || api.request.Status.Reason != "GuardArmed" {
		t.Fatalf("lost pending recovery: %+v %v", api.request.Status, err)
	}
	h.state.Last, h.state.Active = h.state.Active, nil
	h.state.Last.Phase, h.state.Last.GuardPhase = "rolled-back", "restoring"
	h.state.Last.Ended = time.Now()
	if err := op.Sync(t.Context()); err != nil || api.request.Status.GuardPhase != "restoring" ||
		api.request.Status.Reason != "RolledBack" || h.calls != 1 {
		t.Fatalf("wrong recovery result: %+v %v", api.request.Status, err)
	}
}

func TestCoreArguments(t *testing.T) {
	_, api, _ := fixture()
	api.request.Spec.MaxPauseMS = 750
	api.request.Spec.Profile = "balanced"
	got := api.request.Spec.arguments(strings.Repeat("b", 32))
	want := []string{"--if-owner", "a/" + generation, "--transaction-id", strings.Repeat("b", 32), "--profile", "balanced", "--max-pause-ms", "750", "move", "demo", "b"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestStalledMoveExplainsTheRefusal(t *testing.T) {
	op, api, h := fixture()
	h.run = func(m Migration, id string) error {
		h.state.Last = &Job{ID: id, Workload: "demo", Phase: "rolled-back", From: Owner{"a", generation}, To: Owner{"b", id}, Ended: time.Now(),
			Rounds: []Round{{Decision: "baseline"}, {Decision: "stalled", EstimatedPauseMS: 1694}}}
		return errors.New("sensitive local details")
	}
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	s := api.request.Status
	if s.Phase != "Failed" || s.Reason != "PreCopyStalled" || s.Rounds != 2 || s.EstimatedPauseMS != 1694 || s.PauseMS != nil {
		t.Fatalf("confused an estimate and an actual pause: %+v", s)
	}
}

func TestResidualTransferCanBlockAnOtherwiseAffordablePause(t *testing.T) {
	op, api, h := fixture()
	h.run = func(m Migration, id string) error {
		h.state.Last = &Job{ID: id, Workload: "demo", Phase: "rolled-back", From: Owner{"a", generation}, To: Owner{"b", id}, Ended: time.Now()}
		if err := json.Unmarshal([]byte(`{
			"policy":{"targetDeltaMs":50,"maxPauseMs":999},
			"rounds":[{"decision":"stalled","deltaMs":70,"estimatedPauseMs":575}]
		}`), h.state.Last); err != nil {
			return err
		}
		return errors.New("local diagnostic")
	}
	if err := op.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := wait(t.Context(), nil, api.request)
	if err == nil || !strings.Contains(err.Error(), "70 ms") || !strings.Contains(err.Error(), "50 ms") ||
		!strings.Contains(err.Error(), "575 ms") || !strings.Contains(err.Error(), "999 ms") {
		t.Fatalf("missing the binding transfer constraint: %v", err)
	}
}

func TestLiveProgressIsBoundToThisRequest(t *testing.T) {
	_, api, _ := fixture()
	m := api.request
	m.Status = &Status{Phase: "Running", Reason: "Claimed", TransactionID: m.transactionID(), ObservedGeneration: 1}
	j := &Job{ID: m.transactionID(), Workload: "demo", Phase: "preparing", From: Owner{"a", generation}, To: Owner{"b", m.transactionID()},
		Rounds: []Round{{Decision: "baseline", EstimatedPauseMS: 10295}}}
	s, ok := progress(m, j)
	if !ok || s.Phase != "Running" || s.Reason != "PreCopying" || s.Rounds != 1 || s.EstimatedPauseMS != 10295 || s.PauseMS != nil {
		t.Fatalf("%+v", s)
	}
	j.ID = strings.Repeat("0", 32)
	if _, ok := progress(m, j); ok {
		t.Fatal("displayed another transaction as progress")
	}
}

func TestCommitCanExceedItsPauseBudget(t *testing.T) {
	// This move completed after an estimated 914 ms pause. The actual time
	// and policy classification come from the durable receipt.
	op, api, _ := fixture()
	m := api.request
	m.Status = &Status{Phase: "Running", TransactionID: m.transactionID()}
	job := &Job{ID: m.transactionID(), Workload: "demo", Phase: "committed", From: Owner{"a", generation}, To: Owner{"b", m.transactionID()}, Ended: time.Now()}
	err := json.Unmarshal([]byte(`{
		"rounds":[{"decision":"cutover","estimatedPauseMs":914}],
		"policy":{"maxPauseMs":999}, "durationMs":{"holdToActivate":1039},
		"downtime":{"outcome":"over-limit"}
	}`), job)
	if err != nil {
		t.Fatal(err)
	}
	got, err := op.outcome(m, State{Last: job})
	if err != nil {
		t.Fatal(err)
	}
	if got.Phase != "Succeeded" || got.Reason != "Committed" || got.PauseMS == nil || *got.PauseMS != 1039 ||
		got.EstimatedPauseMS != 914 || got.PauseLimitMS != 999 || got.PauseOutcome != "over-limit" {
		t.Fatalf("lost the budget overrun on a committed move: %+v", got)
	}
}
