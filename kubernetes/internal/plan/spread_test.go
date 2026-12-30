package plan

import (
	"strings"
	"testing"
)

const spreadRule = `"topologySpreadConstraints":[{"maxSkew":1,"whenUnsatisfiable":"DoNotSchedule","topologyKey":"kubernetes.io/hostname","labelSelector":{"matchLabels":{"app":"db"}}}]`

func TestHardSpreadCountsAllMovingPeers(t *testing.T) {
	peer := func(ns, node string) string { return neighbor("x", ns, node, `{"app":"db"}`, "") }
	topoPod(t, topologyCluster(spreadRule), NodeMatch)
	// Keep a conservative bound even if the source could still contribute.
	topoPod(t, topologyCluster(spreadRule, peer("app", "b")), NodeBlocked)
	// A controller replacement has already lost that source witness.
	c := topologyCluster(spreadRule, peer("app", "b"))
	c["pods --all-namespaces"] = strings.Replace(c["pods --all-namespaces"], `"name":"db-0"`, `"name":"db-0","ownerReferences":[{"kind":"Unknown","controller":true}]`, 1)
	p := topoPod(t, c, NodeBlocked)
	if len(p.Placement.HardSpread) != 1 || p.Placement.HardSpread[0].WorstSkew != 2 {
		t.Fatal(p.Placement)
	}
	// The final member in a serial move can have all prior siblings on B.
	c = topologyCluster(spreadRule, peer("app", "a"), neighbor("y", "app", "a", `{"app":"db"}`, ""))
	topoPod(t, c, NodeMatch)
	r := topologyReport(t, c, "node/a")
	if r.Pods[0].NodeFit != NodeBlocked || r.Pods[0].Placement.HardSpread[0].WorstSkew != 3 {
		t.Fatal(r)
	}
	topoPod(t, topologyCluster(spreadRule, peer("other", "b")), NodeMatch)
	deleted := strings.Replace(peer("app", "b"), `"metadata":{`, `"metadata":{"deletionTimestamp":"soon",`, 1)
	topoPod(t, topologyCluster(spreadRule, deleted), NodeMatch)
	soft := strings.Replace(spreadRule, "DoNotSchedule", "ScheduleAnyway", 1)
	if v := topoPod(t, topologyCluster(soft), NodeMatch).Placement; v.SoftSpread != 1 || len(v.HardSpread) != 0 {
		t.Fatal(v)
	}
}

func TestSpreadInclusionAndMinimumDomains(t *testing.T) {
	rule := func(extra string) string { return strings.Replace(spreadRule, `"maxSkew":1`, `"maxSkew":1,`+extra, 1) }
	zones := strings.Replace(spreadRule, "kubernetes.io/hostname", "zone", 1)
	topoPod(t, topologyCluster(zones), NodeMatch)
	topoPod(t, topologyCluster(strings.Replace(rule(`"minDomains":2`), "kubernetes.io/hostname", "zone", 1)), NodeBlocked)
	for _, spec := range []string{
		rule(`"minDomains":0`), rule(`"nodeTaintsPolicy":"other"`),
		strings.Replace(spreadRule, "DoNotSchedule", "unsupported", 1),
		strings.Replace(spreadRule, "kubernetes.io/hostname", "missing", 1),
		strings.Replace(spreadRule, `"maxSkew":1`, `"maxSkew":0`, 1),
		strings.Replace(spreadRule, `{"matchLabels":{"app":"db"}}`, "{}", 1),
		rule(`"matchLabelKeys":["app"]`),
	} {
		topoPod(t, topologyCluster(spec), NodeBlocked)
	}
	for _, tt := range []struct{ policy, filter, mode string }{
		{"nodeTaintsPolicy", "taint", "Ignore"}, {"nodeAffinityPolicy", "label", "Honor"},
	} {
		for _, policy := range []string{"Honor", "Ignore", ""} {
			spec := spreadRule
			if policy != "" {
				spec = rule("\"" + tt.policy + "\":\"" + policy + "\"")
			}
			if tt.filter == "label" {
				spec = `"nodeSelector":{"allow":"yes"},` + spec
			}
			c := topologyCluster(spec)
			if tt.filter == "label" {
				c["nodes"] = strings.Replace(c["nodes"], `"kubernetes.io/hostname":"b"`, `"allow":"yes","kubernetes.io/hostname":"b"`, 1)
			} else {
				c["nodes"] = strings.Replace(c["nodes"], `"status":{`, `"spec":{"taints":[{"key":"other","effect":"NoSchedule"}]},"status":{`, 1)
			}
			p := topoPod(t, c, NodeMatch)
			n := 2
			if policy == "Honor" || policy == "" && tt.mode == "Honor" {
				n = 1
			}
			if p.Placement.HardSpread[0].Domains != n {
				t.Fatal(tt, policy, p.Placement)
			}
		}
	}
}
