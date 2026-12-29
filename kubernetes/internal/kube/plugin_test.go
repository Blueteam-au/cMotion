package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func registration(name, owner string) Workload {
	return Workload{
		Metadata: Metadata{Name: name, Generation: 1},
		Spec:     WorkloadSpec{Nodes: []string{"a", "b"}},
		Status:   WorkloadStatus{Phase: "Owned", ObservedGeneration: 1, Owner: owner, OwnerGeneration: generation},
	}
}

type cluster struct {
	items   []Workload
	calls   []string
	fail    string
	replace bool
	timing  Status
	next    *Migration
}

func (c *cluster) Workloads(context.Context) ([]Workload, error) { return c.items, nil }
func (c *cluster) Create(_ context.Context, m Migration) (Migration, error) {
	step := m.Spec.Action + "/" + m.Spec.Workload
	c.calls = append(c.calls, step)
	m.Metadata.UID = requestUID
	m.Metadata.Name = fmt.Sprintf("request-%d", len(c.calls))
	m.Metadata.Generation = 1
	m.Status = &Status{Phase: "Succeeded", Reason: "Checked", ObservedGeneration: 1}
	if step == c.fail {
		m.Status.Phase, m.Status.Reason = "Failed", "CheckFailed"
	} else if m.Spec.Action == "Move" {
		m.Status.Reason = "Committed"
		m.Status.TransactionID = m.transactionID()
		m.Status.PauseMS = c.timing.PauseMS
		m.Status.PauseLimitMS = c.timing.PauseLimitMS
		m.Status.PauseOutcome = c.timing.PauseOutcome
		for i := range c.items {
			if c.items[i].Metadata.Name == m.Spec.Workload {
				c.items[i].Status.Owner = m.Spec.Target
				c.items[i].Status.OwnerGeneration = m.Status.TransactionID
			}
		}
	}
	if c.replace {
		m.Status = nil
	}
	return m, nil
}

func TestPluginSurfacesCommittedOverrun(t *testing.T) {
	hold := int64(1039)
	c := &cluster{items: []Workload{registration("demo", "a")},
		timing: Status{PauseMS: &hold, PauseLimitMS: 999, PauseOutcome: "over-limit"}}
	var out bytes.Buffer
	if err := (Command{Action: "move", Name: "demo", Wait: true}).Run(t.Context(), c, &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Committed", "1039 ms", "over-limit", "999 ms"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %q", want, out.String())
		}
	}
}
func (c *cluster) Get(_ context.Context, name string) (Migration, error) {
	if c.next != nil {
		return *c.next, nil
	}
	return Migration{Metadata: Metadata{Name: name, UID: "replacement"}, Status: &Status{Phase: "Succeeded"}}, nil
}

func TestWaitFollowsArmedRecoveryGuard(t *testing.T) {
	_, api, _ := fixture()
	m := api.request
	m.Status = &Status{Phase: "RecoveryRequired", Reason: "GuardArmed", ObservedGeneration: 1, TransactionID: m.transactionID()}
	final := m
	final.Status = &Status{Phase: "Succeeded", Reason: "Committed", ObservedGeneration: 1,
		TransactionID: m.transactionID(), GuardPhase: "committing"}
	if s, err := wait(t.Context(), &cluster{next: &final}, m); err != nil || s.GuardPhase != "committing" {
		t.Fatalf("stopped before recovery: %+v %v", s, err)
	}
	m.Status.Reason = "ActiveTransaction"
	if _, err := wait(t.Context(), nil, m); err == nil || !strings.Contains(err.Error(), "RecoveryRequired") {
		t.Fatalf("expected manual intervention: %v", err)
	}
}

func TestRollbackShowsActualHoldAndGuardPhase(t *testing.T) {
	_, api, _ := fixture()
	m := api.request
	hold := int64(3048)
	m.Status = &Status{Phase: "Failed", Reason: "RolledBack", ObservedGeneration: 1, GuardPhase: "restoring",
		PauseMS: &hold, PauseOutcome: "over-limit", PauseLimitMS: 999, EstimatedPauseMS: 635}
	_, err := wait(t.Context(), nil, m)
	if err == nil || !strings.Contains(err.Error(), "3048 ms") || !strings.Contains(err.Error(), "restoring") ||
		!strings.Contains(err.Error(), "over-limit") || strings.Contains(err.Error(), "635 ms") {
		t.Fatalf("missing measured recovery gap: %v", err)
	}
}

func TestEvacuationChecksEveryoneFirst(t *testing.T) {
	for stop, summary := range map[string]string{
		"Check/registry": "stopped at the registry check. No moves submitted",
		"Move/catalog":   "stopped at catalog. Confirmed 0 of 2 moves",
		"Move/registry":  "stopped at registry. Confirmed 1 of 2 moves",
		"":               "",
	} {
		c := &cluster{items: []Workload{registration("registry", "a"), registration("other", "b"), registration("catalog", "a")}, fail: stop}
		var out bytes.Buffer
		err := (Command{Action: "evacuate", Name: "a", Wait: true}).Run(t.Context(), c, &out)
		expected := []string{"Check/catalog", "Check/registry", "Move/catalog", "Move/registry"}
		if stop != "" {
			expected = expected[:slices.Index(expected, stop)+1]
		}
		if !slices.Equal(c.calls, expected) || (err != nil) != (stop != "") {
			t.Fatalf("stop=%s calls=%v err=%v output=%s", stop, c.calls, err, out.String())
		}
		if err != nil && (!strings.Contains(err.Error(), summary) || !strings.Contains(err.Error(), "request-")) {
			t.Fatalf("missing progress or original request on %s: %v", stop, err)
		}
	}
}

// Simulate a second owner change after the last move committed, before
// the maintainer receives the final ownership report.
type changedOwner struct{ *cluster }

func (c changedOwner) Workloads(context.Context) ([]Workload, error) {
	if len(c.calls) > 0 {
		c.items[0].Status.OwnerGeneration = generation
	}
	return c.items, nil
}

func TestEvacuationRequiresExactFinalOwnerGeneration(t *testing.T) {
	api := changedOwner{&cluster{items: []Workload{registration("demo", "a")}}}
	var out bytes.Buffer
	err := (Command{Action: "evacuate", Name: "a", Wait: true}).Run(t.Context(), api, &out)
	if err == nil || !strings.Contains(err.Error(), "confirm") || strings.Contains(out.String(), "Confirmed") ||
		!slices.Equal(api.calls, []string{"Check/demo", "Move/demo"}) {
		t.Fatalf("accepted a different generation or replayed a move: %v %v %s", err, api.calls, out.String())
	}
}

func TestPreflightUsesRequestedMovePolicy(t *testing.T) {
	w := registration("demo", "a")
	cmd := Command{Action: "evacuate", Name: "a", Wait: true, Profile: "balanced", MaxPauseMS: 750}
	plan, err := cmd.plan([]Workload{w})
	if err != nil || len(plan) != 2 {
		t.Fatalf("unexpected plan: %v %v", plan, err)
	}
	want := plan[1].Spec
	want.Action = "Check"
	if plan[0].Spec != want || want.MaxPauseMS != 750 || want.Profile != "balanced" {
		t.Fatalf("check and move policies differ: %v", plan)
	}
	cmd.Action, cmd.Name = "check", "demo"
	check, err := cmd.plan([]Workload{w})
	if err != nil || len(check) != 1 || check[0].Spec != want {
		t.Fatalf("explicit check differs from preflight: %v %v", check, err)
	}
	args := []string{"--if-owner", "a/" + generation, "--profile", "balanced", "--max-pause-ms", "750", "check", "demo", "b"}
	if got := check[0].Spec.arguments(""); !slices.Equal(got, args) {
		t.Fatalf("unexpected host arguments: %v", got)
	}
}

func TestNoPartialPlan(t *testing.T) {
	for _, scenario := range []string{"ambiguous", "stopped", "unobserved", "stale", "same node", "wrong target", "async"} {
		t.Run(scenario, func(t *testing.T) {
			cmd := Command{Action: "evacuate", Name: "a", Wait: true}
			w := registration("z", "a")
			switch scenario {
			case "ambiguous":
				w.Spec.Nodes = append(w.Spec.Nodes, "c")
			case "stopped":
				w.Status.Phase = "Stopped"
			case "unobserved":
				w.Status = WorkloadStatus{}
			case "stale":
				w.Metadata.Generation = 2
			case "same node":
				cmd.To = "a"
			case "wrong target":
				cmd.To = "c"
			case "async":
				cmd.Wait = false
			}
			c := &cluster{items: []Workload{registration("first", "a"), w}}
			if err := cmd.Run(t.Context(), c, &bytes.Buffer{}); err == nil || len(c.calls) > 0 {
				t.Fatalf("accepted partial evacuation %v", c.calls)
			}
		})
	}
}

func TestPreviewPinsTheObservedOwner(t *testing.T) {
	c := &cluster{items: []Workload{registration("registry", "a")}}
	c.items[0].Metadata.Namespace = "operations"
	cmd := Command{Action: "move", Name: "registry", To: "b", Profile: "balanced", MaxPauseMS: 750, DryRun: true}
	var out bytes.Buffer
	if err := cmd.Run(t.Context(), c, &out); err != nil {
		t.Fatal(err)
	}
	var m Migration
	if err := json.Unmarshal(out.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	if len(c.calls) > 0 || m.Kind != "Migration" || m.APIVersion != "cmotion.blueteam.au/v1alpha1" ||
		m.Metadata.GenerateName == "" || m.Metadata.Namespace != "operations" ||
		m.Spec != (Spec{Action: "Move", Workload: "registry", Source: "a", SourceGeneration: generation, Target: "b", Profile: "balanced", MaxPauseMS: 750}) {
		t.Fatalf("unexpected preview %s", out.String())
	}
}

func TestWaitRefusesReplacedRequest(t *testing.T) {
	c := &cluster{items: []Workload{registration("demo", "a")}, replace: true}
	err := (Command{Action: "check", Name: "demo", To: "b", Wait: true}).Run(t.Context(), c, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "replaced") {
		t.Fatalf("err=%v", err)
	}
}

func TestRejectBadCommands(t *testing.T) {
	for _, cmd := range []Command{
		{Action: "move", Name: "absent", To: "b"},
		{Action: "check", Name: "demo", To: "b", MaxPauseMS: 1000},
		{Action: "move", Name: "demo", To: "b", Profile: "unlimited"},
		{Action: "move", Name: "demo", To: "b", MaxPauseMS: -1},
		{Action: "evacuate", Name: "c", Wait: true},
		{Action: "bootstrap", Name: "demo", To: "b"},
	} {
		c := &cluster{items: []Workload{registration("demo", "a")}}
		if err := cmd.Run(t.Context(), c, &bytes.Buffer{}); err == nil || len(c.calls) != 0 {
			t.Fatalf("accepted %+v", cmd)
		}
	}
}

func TestWaitReportsEstimatedPauseOnRefusal(t *testing.T) {
	_, api, _ := fixture()
	m := api.request
	m.Status = &Status{Phase: "Failed", Reason: "PreCopyStalled", ObservedGeneration: 1, Rounds: 5, EstimatedPauseMS: 1694}
	_, err := wait(t.Context(), nil, m)
	if err == nil || !strings.Contains(err.Error(), "1694 ms") || !strings.Contains(err.Error(), "5") {
		t.Fatalf("missing last forecast: %v", err)
	}
}
