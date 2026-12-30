package main

import (
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// These fields concern the Kubernetes Pod. The OCI fingerprint separately
// binds the effective container resources and the running process.
type workloadPolicy struct {
	Spread      []map[string]any `json:",omitempty"`
	Selector    map[string]string
	Affinity    map[string]any
	Resources   map[string]map[string]string
	Tolerations []map[string]any
	Readiness   map[string]any
}

// Only the two-worker fixture with one independently routed replica is
// qualified. A positive inventory alone does not authorize a migration.
type placementReceipt struct {
	Workers map[string]string
	Audit   plan.PlacementAudit
}

func (p *placementReceipt) valid() bool {
	if p == nil {
		return false
	}
	a := p.Audit
	left, right := p.Workers["worker-a"], p.Workers["worker-b"]
	return len(p.Workers) == 2 && left != "" && right != "" && left != right &&
		a.Compatible && a.RequiredAffinity == 1 && a.RequiredAntiAffinity == 1 && a.MissingAffinity == 0 &&
		a.IncomingConflicts == 0 && a.ExistingConflicts == 0 && a.PreferredTerms == 0 && a.SoftSpread == 0 &&
		len(a.HardSpread) == 1 && a.HardSpread[0] == (plan.SpreadAudit{Domains: 2, MinimumDomains: 2, MaximumSkew: 1, WorstSkew: 1})
}

func topologyRule(key, value string) map[string]any {
	return map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": []any{
		map[string]any{"topologyKey": "kubernetes.io/hostname",
			"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "motion-runtime"}},
			"labelSelector":     map[string]any{"matchLabels": map[string]any{key: value}}},
	}}
}

func (s state) validPlacement() bool {
	p := s.OriginalPolicy
	if s.EvictionPlacement != nil {
		return false
	}
	if p == nil || len(p.Spread) == 0 && p.Affinity["podAffinity"] == nil && p.Affinity["podAntiAffinity"] == nil {
		return s.OriginalPlacement == nil
	}
	if !s.OriginalPlacement.valid() || s.Storage != "none" || s.Sibling != nil || len(p.Spread) != 1 ||
		s.OriginalPlacement.Workers[s.Source.Node] == "" || s.OriginalPlacement.Workers[s.Target] == "" ||
		!reflect.DeepEqual(p.Affinity["podAffinity"], topologyRule("runtime.cmotion.test/witness", "ready")) ||
		!reflect.DeepEqual(p.Affinity["podAntiAffinity"], topologyRule("runtime.cmotion.test/blocked", "test")) {
		return false
	}
	rule := p.Spread[0]
	selector := map[string]any{"matchLabels": map[string]any{"app": s.App}}
	return rule["topologyKey"] == "runtime.cmotion.test/rack" && rule["whenUnsatisfiable"] == "DoNotSchedule" &&
		rule["maxSkew"] == float64(1) && rule["minDomains"] == float64(2) &&
		rule["nodeAffinityPolicy"] == "Ignore" && rule["nodeTaintsPolicy"] == "Ignore" &&
		reflect.DeepEqual(rule["labelSelector"], selector)
}

func (p *placementReceipt) matchesQueue(e evacuation, audited bool) bool {
	if p == nil {
		return !audited
	}
	return audited && p.valid() && p.Workers[e.From] == e.FromUID && p.Workers[e.To] == e.ToUID
}

func (p *placementReceipt) matchesRow(r *plan.PlacementAudit) bool {
	if p == nil {
		return r == nil
	}
	return r != nil && reflect.DeepEqual(*r, p.Audit)
}

func (s state) initialPolicy() bool {
	if !s.validPlacement() || s.ReservedPolicy != nil || s.ReadyPolicy != nil || s.PublishedPolicy != nil {
		return false
	}
	p := s.OriginalPolicy
	if p == nil {
		return true
	}
	_, pinned := p.Selector["kubernetes.io/hostname"]
	socket, _ := p.Readiness["tcpSocket"].(map[string]any)
	return !pinned && len(p.Selector) != 0 && p.Affinity["nodeAffinity"] != nil && len(p.Tolerations) != 0 &&
		len(p.Resources["requests"]) != 0 && len(p.Resources["limits"]) != 0 && !s.DirectTCP && s.Group == nil &&
		len(socket) == 1 && socket["port"] == float64(6379) && p.Readiness["exec"] == nil &&
		p.Readiness["grpc"] == nil && p.Readiness["httpGet"] == nil
}

func (s state) preservesPolicy(n state) bool {
	// Observations arrive exactly once. Rollback before admission has no
	// replacement to inspect. A published owner must retain all receipts.
	same := func(phase string, before, next *workloadPolicy) bool {
		if n.Phase == phase {
			return before == nil && reflect.DeepEqual(s.OriginalPolicy, next)
		}
		return reflect.DeepEqual(before, next)
	}
	if !reflect.DeepEqual(s.OriginalPlacement, n.OriginalPlacement) {
		return false
	}
	if n.Phase == "Evicting" && s.OriginalPlacement != nil {
		if s.Kind == "Pod" || s.EvictionPlacement != nil || !reflect.DeepEqual(s.OriginalPlacement, n.EvictionPlacement) {
			return false
		}
	} else if !reflect.DeepEqual(s.EvictionPlacement, n.EvictionPlacement) {
		return false
	}
	return reflect.DeepEqual(s.OriginalPolicy, n.OriginalPolicy) &&
		same("Reserved", s.ReservedPolicy, n.ReservedPolicy) &&
		same("Commit", s.ReadyPolicy, n.ReadyPolicy) &&
		same("Activated", s.PublishedPolicy, n.PublishedPolicy)
}
