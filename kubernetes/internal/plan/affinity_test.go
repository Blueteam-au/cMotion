package plan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func topologyCluster(spec string, more ...string) cluster {
	c := base()
	src := strings.TrimSuffix(strings.TrimPrefix(c["pods"], `{"items":[`), "]}")
	if spec != "" {
		src = strings.Replace(src, `"nodeName":"a"`, `"nodeName":"a",`+spec, 1)
	}
	c["pods --all-namespaces"] = `{"items":[` + strings.Join(append([]string{src}, more...), ",") + "]}"
	// No reads of a separate (possibly newer) scoped copy of this Pod.
	delete(c, "pods")
	c["namespaces"] = `{"items":[{"metadata":{"name":"app","uid":"n1","labels":{"tenant":"one"}}},
	{"metadata":{"name":"other","uid":"n2","labels":{"tenant":"two"}}}]}`
	var nodes []string
	for _, name := range []string{"a", "b"} {
		v := strings.Replace(c["nodes "+name], `"labels":{`, `"labels":{"kubernetes.io/hostname":"`+name+`",`, 1)
		v = strings.Replace(v, `"status":{`, `"status":{"allocatable":{"cpu":"2","memory":"2Gi","pods":"20"},`, 1)
		nodes = append(nodes, v)
		delete(c, "nodes "+name)
	}
	c["nodes"] = `{"items":[` + strings.Join(nodes, ",") + "]}"
	return c
}

func neighbor(id, ns, node, labels, spec string) string {
	if spec != "" {
		spec = "," + spec
	}
	if ns == "app" {
		id = "visible-" + id
	} else {
		id = "private-" + id
	}
	return fmt.Sprintf(`{"metadata":{"name":"%s","uid":"uid-%s","resourceVersion":"3","namespace":"%s","labels":%s},
	"spec":{"nodeName":"%s"%s},"status":{"phase":"Running"}}`, id, id, ns, labels, node, spec)
}

func topologyReport(t *testing.T, c cluster, kind string) Report {
	t.Helper()
	r, err := Inspect(context.Background(), c, Options{Resource: kind, Namespace: "app", To: "b", AuditPlacement: true})
	if err != nil || r.Executable || !r.PlacementAudited || len(r.Pods) == 0 {
		t.Fatalf("%v %+v", err, r)
	}
	raw, _ := json.Marshal(r)
	for _, hidden := range []string{"private-", "tenant", "dont-print", "hidden-label"} {
		if strings.Contains(string(raw), hidden) {
			t.Fatalf("leaked %s from placement audit", hidden)
		}
	}
	return r
}

func topoPod(t *testing.T, c cluster, want NodeFit) PodPlan {
	t.Helper()
	r := topologyReport(t, c, "pod/db-0")
	p := r.Pods[0]
	if len(r.Pods) != 1 || p.NodeFit != want || p.Placement == nil || p.Placement.Compatible != (want == NodeMatch) {
		t.Fatalf("wanted %s, got %+v, %+v", want, p, p.Placement)
	}
	return p
}

const requiredTerm = `"affinity":{"%s":{"requiredDuringSchedulingIgnoredDuringExecution":[%s]}}`
const termByHostname = `{"topologyKey":"kubernetes.io/hostname","labelSelector":{"matchLabels":{"app":"db"}}%s}`

func affinityRule(kind, extra string) string {
	return fmt.Sprintf(requiredTerm, kind, fmt.Sprintf(termByHostname, extra))
}

func TestIncomingAndExistingPodAffinity(t *testing.T) {
	resident := neighbor("x", "other", "b", `{"app":"db","hidden-label":"x"}`, "")
	cross := `,"namespaceSelector":{"matchLabels":{"tenant":"two"}}`
	other := `,"namespaces":["other"]`
	for _, tt := range []struct {
		rule, ns string
		fit      NodeFit
	}{
		{"podAffinity", "", NodeBlocked}, {"podAffinity", cross, NodeMatch},
		{"podAffinity", other, NodeMatch}, {"podAffinity", `,"namespaces":["app"]` + cross, NodeMatch},
		{"podAntiAffinity", cross, NodeBlocked}, {"podAntiAffinity", "", NodeMatch},
		{"podAntiAffinity", `,"namespaceSelector":{}`, NodeBlocked},
	} {
		topoPod(t, topologyCluster(affinityRule(tt.rule, tt.ns), resident), tt.fit)
	}
	// Existing hard anti-affinity is checked even without incoming terms.
	existing := func(node, ns string) string {
		return neighbor("x", "other", node, `{}`, affinityRule("podAntiAffinity", ns))
	}
	topoPod(t, topologyCluster("", existing("b", "")), NodeMatch)
	p := topoPod(t, topologyCluster("", existing("b", `,"namespaces":["app"]`)), NodeBlocked)
	if p.Placement.ExistingConflicts != 1 {
		t.Fatal(p.Placement)
	}
	topoPod(t, topologyCluster("", existing("a", `,"namespaceSelector":{}`)), NodeMatch)
	topoPod(t, topologyCluster("", strings.Replace(existing("a", `,"namespaceSelector":{}`), "kubernetes.io/hostname", "zone", 1)), NodeBlocked)
	// Missing topology information must not produce a clearance.
	topoPod(t, topologyCluster("", strings.Replace(existing("a", `,"namespaceSelector":{}`), "kubernetes.io/hostname", "unknown", 1)), NodeBlocked)
}

func TestAffinityMustSurviveSerialMoves(t *testing.T) {
	rule := strings.Replace(affinityRule("podAffinity", ""), "kubernetes.io/hostname", "zone", 1)
	peer := neighbor("x", "app", "a", `{"app":"db"}`, "")
	topoPod(t, topologyCluster(rule, peer), NodeMatch)
	r := topologyReport(t, topologyCluster(rule, peer), "node/a")
	if len(r.Pods) != 2 || r.Pods[0].NodeFit != NodeBlocked {
		t.Fatalf("depended on a moving peer %+v", r)
	}
	anti := affinityRule("podAntiAffinity", "")
	for _, c := range []cluster{topologyCluster(anti, peer), topologyCluster("", neighbor("x", "app", "a", `{}`, anti))} {
		r = topologyReport(t, c, "node/a")
		if r.Pods[0].NodeFit != NodeBlocked {
			t.Fatal("moving peers would conflict at the destination")
		}
	}
	// Two independent matches for different required terms are insufficient.
	one := fmt.Sprintf(termByHostname, "")
	two := strings.Replace(one, `"app":"db"`, `"role":"cache"`, 1)
	rule = fmt.Sprintf(requiredTerm, "podAffinity", one+","+two)
	topoPod(t, topologyCluster(rule, neighbor("x", "app", "b", `{"app":"db"}`, ""),
		neighbor("y", "app", "b", `{"role":"cache"}`, "")), NodeBlocked)
	topoPod(t, topologyCluster(rule, neighbor("z", "app", "b", `{"app":"db","role":"cache"}`, "")), NodeMatch)
}

func TestAdmittedLabelKeysAndTerms(t *testing.T) {
	for _, tt := range []struct {
		keys, op string
		fit      NodeFit
	}{
		{"matchLabelKeys", "In", NodeBlocked}, {"mismatchLabelKeys", "NotIn", NodeMatch},
	} {
		term := fmt.Sprintf(`{"topologyKey":"kubernetes.io/hostname","%s":["app"],"labelSelector":{"matchExpressions":[{"key":"app","operator":"%s","values":["db"]}]}}`, tt.keys, tt.op)
		spec := fmt.Sprintf(requiredTerm, "podAntiAffinity", term)
		peer := neighbor("p", "app", "b", `{"app":"db"}`, "")
		topoPod(t, topologyCluster(spec, peer), tt.fit)
		topoPod(t, topologyCluster(strings.Replace(spec, `["db"]`, `["different"]`, 1), peer), NodeBlocked)
		topoPod(t, topologyCluster(strings.Replace(spec, tt.op, "Unknown", 1), peer), NodeBlocked)
	}
	term := fmt.Sprintf(requiredTerm, "podAntiAffinity", `{"topologyKey":"zone","labelSelector":null}`)
	topoPod(t, topologyCluster(term), NodeMatch)
	topoPod(t, topologyCluster(strings.Replace(term, "null", "{}", 1)), NodeBlocked)
	soft := `"affinity":{"podAntiAffinity":{"preferredDuringSchedulingIgnoredDuringExecution":[{"weight":100,"podAffinityTerm":{"topologyKey":"zone","labelSelector":{}}}]}}`
	if p := topoPod(t, topologyCluster(soft), NodeMatch); p.Placement.PreferredTerms != 1 {
		t.Fatal(p.Placement)
	}
}

func TestAffinityAuditRequiresCompleteInventory(t *testing.T) {
	o := Options{Resource: "pod/db-0", Namespace: "app", To: "b", AuditPlacement: true}
	for _, key := range []string{"nodes", "namespaces", "pods --all-namespaces"} {
		c := topologyCluster("")
		delete(c, key)
		if _, err := Inspect(context.Background(), c, o); !errors.Is(err, errForbidden) {
			t.Fatal(key, err)
		}
		for _, remainder := range []string{`"continue":"more"`, `"remainingItemCount":1`} {
			c = topologyCluster("")
			c[key] = strings.Replace(c[key], "{", `{"metadata":{`+remainder+"},", 1)
			if _, err := Inspect(context.Background(), c, o); err == nil {
				t.Fatal("incomplete inventory", key)
			}
		}
	}
	peer := neighbor("x", "other", "b", `{}`, "")
	for _, c := range []cluster{topologyCluster("", peer, peer), topologyCluster("", neighbor("y", "missing", "b", `{}`, "")),
		topologyCluster("", neighbor("y", "other", "gone", `{}`, ""))} {
		if _, err := Inspect(context.Background(), c, o); err == nil {
			t.Fatal("inconsistent inventory")
		}
	}
	// Opt-in reads must never expand the output or VM scope.
	c := topologyCluster("", peer)
	r := topologyReport(t, c, "pod/db-0")
	if r.Scope != "app" || len(r.Pods) != 1 || !slices.ContainsFunc(r.Capacity, func(v Capacity) bool {
		return v.Resource == "pods" && v.VisibleRequests == "1"
	}) {
		t.Fatal("missing other namespace from capacity", r)
	}
	c = base()
	c["pods"] = strings.Replace(c["pods"], `"nodeName":"a"`, `"nodeName":"a",`+affinityRule("podAntiAffinity", ""), 1)
	p := inspect(t, c, "pod/db-0").Pods[0]
	if p.NodeFit != NodeBlocked || p.Placement != nil {
		t.Fatal("unexpected implicit audit", p)
	}
}
