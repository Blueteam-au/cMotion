package localproof

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func pvAt(node, rv, prior string) object {
	meta := object{"uid": "pv", "name": Catalog, "resourceVersion": rv, "generation": 1}
	if prior != "" {
		meta["annotations"] = object{mark: marker(prior)}
	}
	return object{"kind": "PersistentVolume", "apiVersion": "v1", "metadata": meta, "status": object{"phase": "Bound"},
		"spec": object{"nodeAffinity": affinity(node), "persistentVolumeReclaimPolicy": "Retain",
			"capacity": object{"storage": "1Gi"}, "volumeMode": "Filesystem", "accessModes": []any{"ReadWriteOnce"},
			"local": object{"path": Path}, "claimRef": object{"uid": "claim", "namespace": "motion-runtime", "name": Catalog}}}
}

func pvBytes(t *testing.T, obj object) []byte {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestGuardedAffinityPatch(t *testing.T) {
	a, b := "worker-a", "worker-b"
	tx := strings.Repeat("3", 64)
	for _, prior := range []string{"", strings.Repeat("9", 64)} {
		src := pvAt(a, "10", prior)
		raw := pvBytes(t, src)
		p, err := ObservePV(raw)
		if err != nil || !p.Valid() || p.Node != a {
			t.Fatal(p, err)
		}
		data, err := p.Patch(raw, tx, b)
		var ops []object
		if err != nil || json.Unmarshal(data, &ops) != nil || len(ops) != 6 {
			t.Fatal(err)
		}
		for i, path := range []string{"/metadata/uid", "/metadata/resourceVersion", "/spec/claimRef/uid", "/spec/nodeAffinity", "/spec/nodeAffinity"} {
			if ops[i]["path"] != path || i < 4 && ops[i]["op"] != "test" {
				t.Fatal("missing precondition", i)
			}
		}
		if ops[0]["value"] != "pv" || ops[1]["value"] != "10" || ops[2]["value"] != "claim" ||
			!reflect.DeepEqual(ops[3]["value"], affinity(a)) || ops[4]["op"] != "replace" || !reflect.DeepEqual(ops[4]["value"], affinity(b)) ||
			ops[5]["op"] != "add" || prior == "" && (ops[5]["path"] != "/metadata/annotations" || !reflect.DeepEqual(ops[5]["value"], object{mark: marker(tx)})) ||
			prior != "" && (ops[5]["value"] != marker(tx) || ops[5]["path"] != "/metadata/annotations/cmotion.blueteam.au~1local-handoff") {
			t.Fatal("wrong patch")
		}
		for _, rv := range []string{"10", "opaque-new"} {
			next := pvAt(b, rv, tx)
			next["metadata"].(object)["generation"] = 2
			q, err := ObservePV(pvBytes(t, next))
			dry := rv == "10"
			if err != nil || !p.Matches(q, tx, b, dry) || p.Matches(q, tx, b, !dry) || p.Matches(q, prior, b, dry) || p.Matches(q, tx, a, dry) {
				t.Fatal("wrong commit or dry run classification")
			}
			if _, err := p.Patch(pvBytes(t, next), tx, b); err == nil {
				t.Fatal("reapplied completed or dry patch")
			}
		}
		for _, request := range [][2]string{{prior, b}, {tx, a}, {"", b}, {tx, "worker-c"}} {
			if _, err := p.Patch(raw, request[0], request[1]); err == nil {
				t.Fatal("accepted stale marker, bad target or bad transaction")
			}
		}
		a, b = b, a
	}
}

func TestConflictingAffinityObservations(t *testing.T) {
	tx := strings.Repeat("a", 64)
	p, err := ObservePV(pvBytes(t, pvAt("worker-a", "1", "")))
	if err != nil {
		t.Fatal(err)
	}
	for i, mutate := range []func(object, object){
		func(m, s object) { m["uid"] = "reused" },
		func(m, s object) { m["deletionTimestamp"] = "now" },
		func(m, s object) { m["annotations"] = object{mark: marker(tx), "extra": "changed"} },
		func(m, s object) { m["annotations"] = object{mark: ""} },
		func(m, s object) { delete(m, "annotations") },
		func(m, s object) { m["ownerReferences"] = []any{} },
		func(m, s object) { s["mountOptions"] = []any{"ro"} },
		func(m, s object) { s["local"] = object{"path": Path + "/other"} },
		func(m, s object) { s["claimRef"].(object)["uid"] = "other" },
		func(m, s object) { s["claimRef"].(object)["namespace"] = "other" },
		func(m, s object) { s["nodeAffinity"] = affinity("worker-c") },
		func(m, s object) { s["nodeAffinity"].(object)["extra"] = true },
		func(m, s object) { s["csi"] = object{} },
		func(m, s object) { s["storageClassName"] = "other" },
		func(m, s object) { s["capacity"] = object{"storage": "2Gi"} },
		func(m, s object) { s["accessModes"] = []any{"ReadWriteMany"} },
	} {
		o := pvAt("worker-b", "2", tx)
		mutate(o["metadata"].(object), o["spec"].(object))
		q, err := ObservePV(pvBytes(t, o))
		if err == nil && p.Matches(q, tx, "worker-b", false) {
			t.Fatal("accepted competing edit", i)
		}
	}
}
