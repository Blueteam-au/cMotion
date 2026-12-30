package main

import (
	"encoding/json"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func topologyFixture() *placementReceipt {
	return &placementReceipt{Workers: map[string]string{"worker-a": "first", "worker-b": "second"},
		Audit: plan.PlacementAudit{Compatible: true, RequiredAffinity: 1, RequiredAntiAffinity: 1,
			HardSpread: []plan.SpreadAudit{{Domains: 2, MinimumDomains: 2, MaximumSkew: 1, WorstSkew: 1}}}}
}

func TestPlacementReceiptBeforeEviction(t *testing.T) {
	var policy workloadPolicy
	if err := json.Unmarshal([]byte(`{
        "selector":{"pool":"lab"},"affinity":{"nodeAffinity":{"required":"test"}},
        "resources":{"requests":{"cpu":"25m"},"limits":{"cpu":"500m"}},
        "tolerations":[{"effect":"NoSchedule"}],"readiness":{"tcpSocket":{"port":6379}},
        "spread":[{"topologyKey":"runtime.cmotion.test/rack","whenUnsatisfiable":"DoNotSchedule","maxSkew":1,"minDomains":2,
        "nodeAffinityPolicy":"Ignore","nodeTaintsPolicy":"Ignore","labelSelector":{"matchLabels":{"app":"web"}}}]
    }`), &policy); err != nil {
		t.Fatal(err)
	}
	policy.Affinity["podAffinity"] = topologyRule("runtime.cmotion.test/witness", "ready")
	policy.Affinity["podAntiAffinity"] = topologyRule("runtime.cmotion.test/blocked", "test")
	s := state{App: "web", Kind: "Deployment", Storage: "none", Target: "worker-b", Source: task{Node: "worker-a"}, OriginalPolicy: &policy}
	if s.initialPolicy() {
		t.Fatal("accepted topology without proof")
	}
	s.OriginalPlacement = topologyFixture()
	if !s.initialPolicy() {
		t.Fatal("refused valid placement")
	}
	policy.Spread[0]["maxSkew"] = float64(2)
	if s.initialPolicy() {
		t.Fatal("changed limits")
	}
	policy.Spread[0]["maxSkew"] = float64(1)
	s.Phase = "Frozen"
	n := s
	n.Phase = "Evicting"
	if s.preservesPolicy(n) {
		t.Fatal("missing fresh placement")
	}
	n.EvictionPlacement = topologyFixture()
	if !s.preservesPolicy(n) {
		t.Fatal("fresh placement refused")
	}
	n.EvictionPlacement.Workers["worker-a"] = "replaced"
	if s.preservesPolicy(n) {
		t.Fatal("different workers")
	}
	n.EvictionPlacement = topologyFixture()
	n.EvictionPlacement.Audit.ExistingConflicts++
	if s.preservesPolicy(n) {
		t.Fatal("existing conflict")
	}
	n.EvictionPlacement = topologyFixture()
	n.Phase = "Prepared"
	if s.preservesPolicy(n) {
		t.Fatal("early proof")
	}
}

func TestEvacuationRechecksPlacement(t *testing.T) {
	setup := func() (ledger, observation) {
		l, q := pair()
		for name, o := range l.Owners {
			o.Task.Node = "worker-a"
			o.Placement = topologyFixture()
			l.Owners[name] = o
		}
		q.Inventory.Subject.Name = "worker-a"
		q.Inventory.Destination.Name = "worker-b"
		q.Inventory.PlacementAudited = true
		for j := range q.Inventory.Pods {
			q.Inventory.Pods[j].From = "worker-a"
			q.Inventory.Pods[j].Placement = &topologyFixture().Audit
		}
		return l, q
	}
	l, q := setup()
	if _, err := l.observe(q); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*plan.Report){
		func(r *plan.Report) { r.PlacementAudited = false },
		func(r *plan.Report) { r.Destination.UID = "replaced" },
		func(r *plan.Report) { r.Pods[0].Placement = nil },
		func(r *plan.Report) { r.Pods[1].Placement.ExistingConflicts++ },
		func(r *plan.Report) { r.Pods[0].Placement.HardSpread[0].Domains-- },
	} {
		l, q = setup()
		edit(&q.Inventory)
		if _, err := l.observe(q); err == nil {
			t.Fatal("unverified placement allowed")
		}
	}
}
