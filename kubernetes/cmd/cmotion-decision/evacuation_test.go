package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func pair() (ledger, observation) {
	s := fresh()
	s.Phase = "Committed"
	raw, _ := json.Marshal(s)
	other := task{UID: "managed", Name: "db-0", Node: "a"}
	l := ledger{Namespace: s.Namespace, Owners: map[string]owner{
		"redis": {Task: src, Kind: "Pod", Service: s.Service, Storage: s.Storage},
		"store": {Task: other, Kind: "StatefulSet"},
	}, Current: raw, Seen: map[string]bool{s.Tx: true}}
	r := plan.Report{Scope: "all namespaces",
		Subject:     plan.Identity{Kind: "Node", Name: "a", UID: "first"},
		Destination: plan.Identity{Kind: "Node", Name: "b", UID: "second"},
		Evacuation:  &plan.Evacuation{WholeNode: true, Cordoned: true}}
	for _, actor := range []task{src, other} {
		p := plan.PodPlan{Identity: plan.Identity{Kind: "Pod", Namespace: "motion-runtime", Name: actor.Name, UID: actor.UID}, From: "a", FromUID: "first"}
		if actor == other {
			p.Budgets = []plan.Budget{{Identity: plan.Identity{UID: "budget"}, Current: true, DisruptionsAllowed: 1}}
		}
		r.Evacuation.Remaining = append(r.Evacuation.Remaining, p.Identity)
		r.Pods = append(r.Pods, p)
	}
	return l, observation{ID: strings.Repeat("d", 64), Namespace: s.Namespace, Order: []string{"redis", "store"}, Inventory: r}
}

func TestRejectUnsafeEvacuation(t *testing.T) {
	for _, change := range []func(*observation){
		func(q *observation) { q.Inventory.Evacuation.WholeNode = false },
		func(q *observation) { q.Inventory.Evacuation.Cordoned = false },
		func(q *observation) { q.Inventory.Subject.UID = q.Inventory.Destination.UID },
		func(q *observation) { q.Order[1] = q.Order[0] },
		func(q *observation) { q.Order = q.Order[:1] },
		func(q *observation) { q.Namespace = "other" },
		func(q *observation) { q.Inventory.Pods[1].Budgets[0].Current = false },
		func(q *observation) { q.Inventory.Pods[1].Budgets[0].DisruptionsAllowed = 0 },
		func(q *observation) { q.Inventory.Pods[1].FromUID = "new-node" },
		func(q *observation) { q.Inventory.Evacuation.Remaining[0].UID = "new-pod" },
		func(q *observation) { q.Inventory.Evacuation.InventoryClear = true },
		func(q *observation) {
			q.Inventory.Pods = append(q.Inventory.Pods, plan.PodPlan{Identity: plan.Identity{UID: "foreign"}})
		},
	} {
		l, req := pair()
		change(&req)
		if _, err := l.observe(req); err == nil || l.active() != nil {
			t.Fatal("unsafe batch admitted", req)
		}
	}
}

func TestEvacuationTracksOnlyCommits(t *testing.T) {
	l, req := pair()
	e, err := l.observe(req)
	if err != nil || e.Next != "redis" || e.Completed != 0 {
		t.Fatal(e, err)
	}
	req.Order = nil
	foreign := req
	foreign.Inventory.Destination.UID = "replaced"
	if _, err := l.observe(foreign); err == nil {
		t.Fatal("worker replacement")
	}
	s := fresh()
	s.Tx = strings.Repeat("1", 64)
	if l.active().advance(state{App: "store", Phase: "Preparing"}) == nil {
		t.Fatal("skipped workload")
	}
	if l.active().advance(s) != nil || l.active().advance(s) == nil {
		t.Fatal("start must consume the inventory")
	}
	s.Phase = "RolledBack"
	if l.active().advance(s) != nil || l.active().Completed != 0 {
		t.Fatal("rollback advanced the cursor")
	}
	if _, err = l.observe(req); err != nil {
		t.Fatal(err)
	}
	for i, app := range []string{"redis", "store"} {
		s.Source = l.Owners[app].Task
		s.App, s.Phase, s.Tx = app, "Preparing", strings.Repeat(string(rune('1'+i)), 64)
		if err = l.active().advance(s); err != nil {
			t.Fatal(err)
		}
		s.Phase, s.Destination = "Committed", dst
		s.Destination.UID = "target-" + app
		if err = l.active().advance(s); err != nil {
			t.Fatal(err)
		}
		l.Seen[s.Tx] = true
		l.Owners[app] = owner{Task: s.Destination}
		if _, err = l.observe(req); err == nil {
			t.Fatal("stale inventory after a commit")
		}
		req.Inventory.Evacuation.Remaining = req.Inventory.Evacuation.Remaining[1:]
		req.Inventory.Pods = req.Inventory.Pods[1:]
		req.Inventory.Evacuation.InventoryClear = i == 1
		// Reload exactly as another process does after a kill.
		raw, _ := json.Marshal(l)
		l = ledger{}
		if err = json.Unmarshal(raw, &l); err != nil {
			t.Fatal(err)
		}
		e, err = l.observe(req)
		if err != nil || e.Completed != i+1 || e.Clear != (i == 1) || i == 0 && e.Next != "store" {
			t.Fatal(e, err)
		}
	}
	req.Order = []string{"redis", "store"}
	if l.active() != nil {
		t.Fatal("batch still active")
	}
	if _, err = l.observe(req); err == nil {
		t.Fatal("replayed batch")
	}
}

func TestLockedEvacuationRecord(t *testing.T) {
	l, req := pair()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := migration.SaveJournal(filepath.Join(dir, "ownership.json"), l); err != nil {
		t.Fatal(err)
	}
	call := func(op string, v any) error {
		raw, _ := json.Marshal(v)
		return run([]string{op, dir}, bytes.NewReader(raw), io.Discard)
	}
	if err := call("evacuate", req); err != nil {
		t.Fatal(err)
	}
	req.Order = nil
	s := fresh()
	s.Tx = strings.Repeat("8", 64)
	if err := call("record", s); err != nil {
		t.Fatal(err)
	}
	if err := call("evacuate", req); err == nil {
		t.Fatal("started a new move during active transaction")
	}
}
