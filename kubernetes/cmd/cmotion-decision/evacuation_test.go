package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func TestEvacuationRequiresRecordedDisk(t *testing.T) {
	l, _ := pair()
	b := csifence.Binding{ClaimUID: "claim", VolumeUID: "volume", Driver: "disk.csi", DriverUID: "driver",
		AccessMode: "ReadWriteOncePod", VolumeKey: tx, FilesystemID: "fs"}
	o := l.Owners["store"]
	o.Storage = "csi"
	o.Publication = &csifence.Observation{
		Binding: b, Registrations: map[string]string{"a": "one", "b": "two"}, Aliases: []string{},
		Consumers:   []csifence.Consumer{{PodUID: o.Task.UID, Node: "a"}},
		Attachments: []csifence.Attachment{{UID: "va", Node: "a", Healthy: true}},
		Mounts:      []csifence.Mount{{PodUID: o.Task.UID, Node: "a"}},
		Provider:    csifence.Provider{VolumeKey: tx, Owner: "a", Generation: 1, Verified: true}}
	l.Owners["store"] = o
	e := evacuation{From: "a", To: "b", Queue: []member{{App: "store", SourceUID: o.Task.UID}}}
	disk := plan.NodeAttachment{Identity: plan.Identity{UID: "va", Kind: "VolumeAttachment"}, ConsumerUID: o.Task.UID,
		Driver: b.Driver, VolumeUID: b.VolumeUID, Attached: true, InUse: true, Healthy: true}
	status := plan.NodeStorage{ReportedAttached: 1, ReportedInUse: 1, Attachments: []plan.NodeAttachment{disk}}
	empty := plan.NodeStorage{NoReportedVolumes: true, Attachments: []plan.NodeAttachment{}}
	if err := e.storage(&l, &status); err != nil {
		t.Fatal(err)
	}
	if e.storage(&l, &empty) == nil {
		t.Fatal("lost track of writer")
	}
	for _, change := range []func(*plan.NodeAttachment){
		func(v *plan.NodeAttachment) { v.UID = "different" }, func(v *plan.NodeAttachment) { v.VolumeUID = "other" },
		func(v *plan.NodeAttachment) { v.Driver = "other" }, func(v *plan.NodeAttachment) { v.Healthy = false },
		func(v *plan.NodeAttachment) { v.ConsumerUID = "other" }, func(v *plan.NodeAttachment) { v.InUse = false },
	} {
		status.Attachments[0] = disk
		change(&status.Attachments[0])
		if e.storage(&l, &status) == nil {
			t.Fatal("accepted unverified attachment")
		}
	}
	status.Attachments[0] = disk
	e.Completed = 1
	if e.storage(&l, &status) == nil || e.storage(&l, &empty) != nil {
		t.Fatal("disk still on source after evacuation")
	}
}

func pair() (ledger, observation) {
	s := fresh()
	s.Phase = "Committed"
	raw, _ := json.Marshal(s)
	other := task{UID: "managed", Name: "db-0", Node: "a", QoS: "Guaranteed"}
	l := ledger{Namespace: s.Namespace, Owners: map[string]owner{
		"redis": {Task: src, Kind: "Pod", Service: s.Service, Storage: s.Storage},
		"store": {Task: other, Storage: "none", Kind: "StatefulSet", SubjectUID: "set", Service: service{"store", "10.1.1.2"},
			Control: &control{UID: "set", Name: "db", Revision: "revision", BudgetUID: "budget", Slot: "0"}},
	}, Current: raw, Seen: map[string]bool{s.Tx: true}}
	r := plan.Report{Scope: "all namespaces",
		Capacity: []plan.Capacity{
			{Resource: "cpu", Allocatable: "2", VisibleRequests: "0.1", IncomingRequests: "0.1"},
			{Resource: "memory", Allocatable: "1000", VisibleRequests: "0", IncomingRequests: "10"},
			{Resource: "pods", Allocatable: "10", VisibleRequests: "1", IncomingRequests: "2"},
		},
		Subject:     plan.Identity{Kind: "Node", Name: "a", UID: "first"},
		Destination: plan.Identity{Kind: "Node", Name: "b", UID: "second"},
		Evacuation: &plan.Evacuation{WholeNode: true, Cordoned: true,
			Storage: &plan.NodeStorage{Attachments: []plan.NodeAttachment{}, NoReportedVolumes: true}}}
	for _, actor := range []task{src, other} {
		p := plan.PodPlan{Identity: plan.Identity{Kind: "Pod", Namespace: "motion-runtime", Name: actor.Name, UID: actor.UID}, From: "a", FromUID: "first", NodeFit: plan.SourceHostname}
		p.QoSClass = actor.QoS
		if actor == other {
			p.Owners = []plan.Identity{{UID: "set", Name: "db", Kind: "StatefulSet"}}
			p.Ordinal = new(int)
			p.Revision = "revision"
			p.Budgets = []plan.Budget{{Identity: plan.Identity{UID: "budget"}, Current: true, DisruptionsAllowed: 1}}
		}
		r.Evacuation.Remaining = append(r.Evacuation.Remaining, p.Identity)
		r.Pods = append(r.Pods, p)
	}
	return l, observation{ID: strings.Repeat("d", 64), Namespace: s.Namespace, Order: []string{"redis", "store"}, Inventory: r}
}

func TestEvacuationRejectsMissingOrChangedEvictionPreview(t *testing.T) {
	l, obs := pair()
	obs.Inventory.EvictionsAudited = true
	for i := range obs.Inventory.Pods {
		obs.Inventory.Pods[i].Eviction = "accepted"
	}
	for _, bad := range []string{"ineligible", "unconfirmed", "retained", ""} {
		obs.Inventory.Pods[1].Eviction = bad
		if _, err := l.observe(obs); err == nil || l.active() != nil {
			t.Fatal("accepted", bad)
		}
	}
	obs.Inventory.Pods[1].Eviction = "accepted"
	if e, err := l.observe(obs); err != nil || !e.CheckEvictions {
		t.Fatal(e, err)
	}
	obs.Order = nil
	obs.Inventory.EvictionsAudited = false
	for i := range obs.Inventory.Pods {
		obs.Inventory.Pods[i].Eviction = ""
	}
	if _, err := l.observe(obs); err == nil || !l.active().CheckEvictions {
		t.Fatal("eviction audit disappeared from queue")
	}
}

func TestWorkerCheckMustRemainCompleteDuringEvacuation(t *testing.T) {
	l, obs := pair()
	ok := plan.WorkerCheck{Source: obs.Inventory.Subject, DistinctBoot: true, Kernel: true, CPU: true, Count: true,
		PageSize: true, Cgroup: true, SecurityModules: "same-names", CRIU: true, Runc: true}
	bad, wrong := ok, ok
	bad.CPU = false
	wrong.Source.UID = "stale"
	for _, checks := range [][]plan.WorkerCheck{{}, {bad}, {wrong}, {ok, ok}} {
		obs.Inventory.WorkerChecks = checks
		if _, err := l.observe(obs); err == nil || l.active() != nil {
			t.Fatal("queued with invalid worker comparison")
		}
	}
	obs.Inventory.WorkerChecks = []plan.WorkerCheck{ok}
	if e, err := l.observe(obs); err != nil || !e.CheckWorkers {
		t.Fatal(e, err)
	}
	obs.Order = nil
	obs.Inventory.WorkerChecks = nil
	if _, err := l.observe(obs); err == nil || !l.active().CheckWorkers {
		t.Fatal("lost required worker comparison after starting")
	}
	obs.Inventory.WorkerChecks = []plan.WorkerCheck{ok}
	if _, err := l.observe(obs); err != nil {
		t.Fatal(err)
	}
}

func TestRejectUnsafeEvacuation(t *testing.T) {
	for _, change := range []func(*observation){
		func(q *observation) { q.Inventory.Evacuation.WholeNode = false },
		func(q *observation) { q.Inventory.Pods[1].QoSClass = "BestEffort" },
		func(q *observation) { q.Inventory.Pods[1].Owners = nil },
		func(q *observation) { q.Inventory.Pods[1].Owners[0].UID = "new-set" },
		func(q *observation) { q.Inventory.Pods[1].Budgets[0].UID = "new-budget" },
		func(q *observation) { q.Inventory.Pods[1].Revision = "new-revision" },
		func(q *observation) { *q.Inventory.Pods[1].Ordinal = 1 },
		func(q *observation) { q.Inventory.Evacuation.Cordoned = false },
		func(q *observation) { q.Inventory.Subject.UID = q.Inventory.Destination.UID },
		func(q *observation) { q.Order[1] = q.Order[0] },
		func(q *observation) { q.Order = q.Order[:1] },
		func(q *observation) { q.Namespace = "other" },
		func(q *observation) { q.Inventory.Pods[1].Budgets[0].Current = false },
		func(q *observation) { q.Inventory.Pods[1].Budgets[0].DisruptionsAllowed = 0 },
		func(q *observation) { q.Inventory.Pods[1].FromUID = "new-node" },
		func(q *observation) { q.Inventory.Pods[1].NodeFit = plan.NodeBlocked },
		func(q *observation) { q.Inventory.Pods[1].NodeFit = plan.NodeMatch },
		func(q *observation) { q.Inventory.Pods[1].NodeFit = "" },
		func(q *observation) { q.Inventory.Capacity = nil },
		func(q *observation) { q.Inventory.Capacity[1].IncomingRequests = "2000" },
		func(q *observation) { q.Inventory.Capacity[2].IncomingRequests = "1" },
		func(q *observation) { q.Inventory.Evacuation.Remaining[0].UID = "new-pod" },
		func(q *observation) { q.Inventory.Evacuation.InventoryClear = true },
		func(q *observation) { q.Inventory.Evacuation.Storage = nil },
		func(q *observation) { q.Inventory.Evacuation.Storage.Attachments = nil },
		func(q *observation) { q.Inventory.Evacuation.Storage.ReportedInUse = 1 },
		func(q *observation) { q.Inventory.Evacuation.Storage.ReportedAttached = 1 },
		func(q *observation) { q.Inventory.Evacuation.Storage.Unmatched = 1 },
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
		req.Inventory.Capacity[2].IncomingRequests = []string{"1", "0"}[i]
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

func TestEvacuationRuntimeObservation(t *testing.T) {
	l, obs := pair()
	start := time.Now().Add(-time.Second).UnixMilli()
	sample := plan.NodeRuntime{ObservedAtMS: start, Ready: 2, MatchedPods: 2, Running: 2}
	r := obs.Inventory.Evacuation
	for _, bad := range []func(*plan.NodeRuntime){
		func(s *plan.NodeRuntime) { s.ObservedAtMS -= 60000 },
		func(s *plan.NodeRuntime) { s.ObservedAtMS += 60000 },
		func(s *plan.NodeRuntime) { s.Retained = 1 },
		func(s *plan.NodeRuntime) { s.MatchedPods-- },
		func(s *plan.NodeRuntime) { s.Conflicts++ },
		func(s *plan.NodeRuntime) { s.Unmatched++ },
		func(s *plan.NodeRuntime) { s.Ready++ },
		func(s *plan.NodeRuntime) { s.Unsettled++ },
		func(s *plan.NodeRuntime) { s.NoResidual = true },
	} {
		other := sample
		bad(&other)
		r.Runtime = &other
		if _, err := l.observe(obs); err == nil || l.active() != nil {
			t.Fatal("queued without valid runtime observations")
		}
	}
	r.Runtime = &sample
	if e, err := l.observe(obs); err != nil || e.RuntimeAtMS != start {
		t.Fatal(e, err)
	}
	obs.Order = nil
	if _, err := l.observe(obs); err == nil {
		t.Fatal("reused prior sample")
	}
	r.Runtime = nil
	if _, err := l.observe(obs); err == nil {
		t.Fatal("lost source runtime inventory")
	}
	r.Runtime = &sample
	sample.ObservedAtMS++
	if _, err := l.observe(obs); err != nil {
		t.Fatal(err)
	}
}

func TestRetainedCSIIdentityCannotChangeAtSameCount(t *testing.T) {
	e := evacuation{From: "a", FromUID: "worker"}
	id := plan.Identity{Kind: "Pod", Name: "csi-node", Namespace: "kube-system", UID: "original"}
	row := plan.PodPlan{Identity: id, Strategy: "retain-daemonset", From: e.From, FromUID: e.FromUID,
		Owners: []plan.Identity{{Kind: "DaemonSet", Name: "driver", UID: "controller", Namespace: id.Namespace}}}
	r := plan.Report{Pods: []plan.PodPlan{row}, Evacuation: &plan.Evacuation{Retained: []plan.Identity{id}}}
	if e.pinRetained(r) != nil || e.Retained[id.UID] != "controller" {
		t.Fatal("failed to bind driver")
	}
	e.RuntimeAtMS = 1
	if e.pinRetained(r) != nil {
		t.Fatal("unchanged identity")
	}
	r.Pods[0].Owners[0].UID = "changed"
	if e.pinRetained(r) == nil {
		t.Fatal("foreign controller")
	}
	r.Pods[0].Owners[0].UID = "controller"
	r.Pods[0].UID = "replacement"
	r.Evacuation.Retained[0].UID = "replacement"
	if e.pinRetained(r) == nil {
		t.Fatal("replaced driver Pod")
	}
	r.Evacuation.Retained = nil
	r.Pods = nil
	if e.pinRetained(r) == nil {
		t.Fatal("missing driver")
	}
}
