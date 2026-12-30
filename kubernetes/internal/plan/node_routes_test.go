package plan

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestNodeReferencesAfterLastPod(t *testing.T) {
	c, opts := nodeFixture()
	opts.AuditRoutes = true
	c["pods --all-namespaces"] = `{"items":[]}`
	c["volumeattachments.storage.k8s.io"] = `{"items":[]}`
	c["nodes a"] = strings.NewReplacer(`"unschedulable":`, `"podCIDR":"10.42.0.0/24","podCIDRs":["10.42.0.0/24","fd00::/96"],"unschedulable":`,
		`"status":{`, `"status":{"addresses":[{"type":"InternalIP","address":"10.5.1.2"},{"type":"Hostname","address":"a"}],`).Replace(c["nodes a"])
	key := sliceResource + " --all-namespaces"
	check := func(endpoint string, clear bool) {
		t.Helper()
		c[key] = `{"items":[{"metadata":{"namespace":"unrelated"},"endpoints":[{` + endpoint + `}]}]}`
		r, err := Inspect(context.Background(), c, opts)
		if err != nil || r.Evacuation == nil || r.Evacuation.InventoryClear != clear || r.Evacuation.Routes == nil || len(r.Evacuation.Remaining) != 0 {
			t.Fatal(r, err)
		}
		ev := r.Evacuation.Routes
		if ev.NoSourceReferences != clear || ev.Unmatched != ev.SourceObservations || !clear && ev.Unmatched == 0 && !ev.InvalidNetwork {
			t.Fatal(ev)
		}
		if !clear && len(r.Blockers) == 0 {
			t.Fatal("no traffic blocker")
		}
		out, _ := json.Marshal(r)
		if strings.Contains(string(out), "10.42.") || strings.Contains(string(out), "fd00:") || strings.Contains(string(out), "10.5.1.") {
			t.Fatal("leaked node addresses")
		}
	}
	check(`"nodeName":"b","addresses":["10.42.1.7"]`, true)
	for _, endpoint := range []string{
		`"nodeName":"a"`, `"addresses":["10.5.1.2"]`, `"addresses":["10.42.0.4"]`,
		`"addresses":["fd00::5"]`, `"addresses":["10.42.0.8"],"conditions":{"ready":false,"terminating":true}`,
		`"nodeName":"b","addresses":["::ffff:10.42.0.6"]`,
	} {
		check(endpoint, false)
	}
	c["nodes a"] = strings.Replace(c["nodes a"], "10.42.0.0/24", "bad", 1)
	check(`"nodeName":"b","addresses":["10.42.1.2"]`, false)
}

func TestNodeReferenceToMember(t *testing.T) {
	c := routeCluster()
	var items struct{ Items []pod }
	if err := json.Unmarshal([]byte(c["pods"]), &items); err != nil {
		t.Fatal(err)
	}
	var group struct{ Items []endpointSlice }
	if err := json.Unmarshal([]byte(c[sliceResource]), &group); err != nil {
		t.Fatal(err)
	}
	i := inventory{pods: items.Items, routes: indexRoutes(items.Items, nil, group.Items)}
	r := i.auditNodeRoutes("a", []Identity{{UID: "pod"}})
	if r.SourceObservations != 1 || r.Unmatched != 0 || r.RetainedObservations != 1 || r.NoSourceReferences {
		t.Fatal(r)
	}
	group.Items[0].Endpoints[0].NodeName = "b"
	r = i.auditNodeRoutes("a", nil)
	if r.Unmatched != 1 || r.SourceObservations != 1 {
		t.Fatal(r)
	}
}
