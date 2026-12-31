package plan

import (
	"encoding/json"
	"strings"
	"testing"
)

func replicaFixture() (LocalPair, cluster) {
	q := LocalPair{Namespace: "app", Active: "a", Standby: "b", Path: "/private-root/active", PodUID: "running",
		From: Identity{Kind: "Node", Name: "a", UID: "node-a"}, To: Identity{Kind: "Node", Name: "b", UID: "node-b"}}
	c := cluster{
		"volumeattachments.storage.k8s.io": `{"items":[]}`,
		"pods --all-namespaces": `{"items":[{"metadata":{"namespace":"app","uid":"running"},"spec":{"nodeName":"a",
 "volumes":[{"persistentVolumeClaim":{"claimName":"a"}}]},"status":{"phase":"Running"}}]}`}
	var pvs, pvcs []string
	for _, n := range []string{"a", "b"} {
		data := func(template string) string { return strings.ReplaceAll(template, "WORKER", n) }
		c["node "+n] = data(`{"metadata":{"name":"WORKER","uid":"node-WORKER","labels":{"kubernetes.io/hostname":"WORKER"}},
  "status":{"conditions":[{"type":"Ready","status":"True"}]}}`)
		pvs = append(pvs, data(`{"metadata":{"name":"pv-WORKER","uid":"disk-WORKER"},"spec":{
  "capacity":{"storage":"1Gi"},"claimRef":{"namespace":"app","name":"WORKER","uid":"claim-WORKER"},
  "local":{"path":"/private-root/active"},"volumeMode":"Filesystem","accessModes":["ReadWriteOnce"],
  "persistentVolumeReclaimPolicy":"Retain",
  "nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[
    {"key":"kubernetes.io/hostname","operator":"In","values":["WORKER"]}]}]}}},"status":{"phase":"Bound"}}`))
		pvcs = append(pvcs, data(`{"metadata":{"name":"WORKER","namespace":"app","uid":"claim-WORKER"},
  "spec":{"resources":{"requests":{"storage":"1Gi"}},"accessModes":["ReadWriteOnce"],
  "volumeMode":"Filesystem","volumeName":"pv-WORKER"},
  "status":{"phase":"Bound","capacity":{"storage":"1Gi"},"accessModes":["ReadWriteOnce"]}}`))
	}
	c["persistentvolumeclaims --all-namespaces"] = `{"items":[` + strings.Join(pvcs, ",") + `]}`
	c["persistentvolumes"] = `{"items":[` + strings.Join(pvs, ",") + `]}`
	return q, c
}

func TestTwoRetainedLocalVolumes(t *testing.T) {
	q, c := replicaFixture()
	v, err := q.Inspect(t.Context(), c)
	if err != nil || v[0].Claim.UID != "claim-a" || v[1].Volume.UID != "disk-b" {
		t.Fatal(v, err)
	}
	encoded, _ := json.Marshal(v)
	if strings.Contains(string(encoded), "private-root") {
		t.Fatal("reported local path")
	}
	for _, change := range [][3]string{
		{"node a", "node-a", "unrelated"},
		{"node b", "True", "False"},
		{"persistentvolumes", `"values":["b"]`, `"values":["a"]`},
		{"persistentvolumes", "claim-b", "claim-a"},
		{"persistentvolumes", "Retain", "Delete"},
		{"persistentvolumes", "private-root", "other"},
		{"persistentvolumes", "1Gi", "2Gi"},
		{"persistentvolumeclaims --all-namespaces", "Bound", "Lost"},
		{"persistentvolumeclaims --all-namespaces", "ReadWriteOnce", "ReadWriteMany"},
		{"persistentvolumeclaims --all-namespaces", "claim-b", "claim-other"},
		{"pods --all-namespaces", "running", "replacement"},
		{"pods --all-namespaces", `"claimName":"a"`, `"claimName":"b"`},
		{"pods --all-namespaces", `"volumes":[`, `"volumes":[{"hostPath":{"path":"/private-root"}},`},
		{"pods --all-namespaces", `"volumes":[`, `"volumes":[{"persistentVolumeClaim":{"claimName":"b"}},`},
		{"volumeattachments.storage.k8s.io", "[]", "[{}]"},
	} {
		q, c := replicaFixture()
		key := change[0]
		c[key] = strings.Replace(c[key], change[1], change[2], 1)
		if _, err := q.Inspect(t.Context(), c); err == nil {
			t.Fatal(change)
		}
	}
	delete(c, "pods --all-namespaces")
	if _, err := q.Inspect(t.Context(), c); err == nil {
		t.Fatal("missing list")
	}
}

func retainedFixture() (LocalPair, cluster) {
	q := LocalPair{RetainClaim: true, Namespace: "motion-runtime", Active: "cmotion-catalog", Standby: "cmotion-catalog",
		Path: "/var/lib/cmotion-replica/active", PodUID: "running",
		From: Identity{Kind: "Node", Name: "worker-a", UID: "node-worker-a"}, To: Identity{Kind: "Node", Name: "worker-b", UID: "node-worker-b"}}
	_, ordinary := replicaFixture()
	const pv = `{"apiVersion":"v1","kind":"PersistentVolume","metadata":{"name":"cmotion-catalog","uid":"disk","resourceVersion":"10"},"spec":{
"capacity":{"storage":"1Gi"},"claimRef":{"namespace":"motion-runtime","name":"cmotion-catalog","uid":"claim"},
"local":{"path":"/var/lib/cmotion-replica/active"},"volumeMode":"Filesystem","accessModes":["ReadWriteOnce"],
"persistentVolumeReclaimPolicy":"Retain","nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[
{"key":"kubernetes.io/hostname","operator":"In","values":["worker-a"]}]}]}}},"status":{"phase":"Bound"}}`
	c := cluster{
		"persistentvolumes cmotion-catalog": pv,
		"persistentvolumes":                 `{"items":[` + pv + `]}`,
		"persistentvolumeclaims --all-namespaces": `{"items":[{"metadata":{"name":"cmotion-catalog","namespace":"motion-runtime","uid":"claim","resourceVersion":"11"},
"spec":{"resources":{"requests":{"storage":"1Gi"}},"accessModes":["ReadWriteOnce"],"volumeMode":"Filesystem","volumeName":"cmotion-catalog"},
"status":{"phase":"Bound","capacity":{"storage":"1Gi"},"accessModes":["ReadWriteOnce"]}}]}`,
		"volumeattachments.storage.k8s.io": `{"items":[]}`,
		"pods --all-namespaces": `{"items":[{"metadata":{"namespace":"motion-runtime","uid":"running"},"spec":{"nodeName":"worker-a",
"volumes":[{"persistentVolumeClaim":{"claimName":"cmotion-catalog"}}]},"status":{"phase":"Running"}}]}`,
	}
	for _, w := range []string{"a", "b"} {
		c["node worker-"+w] = strings.NewReplacer(`"`+w+`"`, `"worker-`+w+`"`, "node-"+w, "node-worker-"+w).Replace(ordinary["node "+w])
	}
	return q, c
}

func TestRetainOneClaimRequiresExplicitStrategyAndSoleWriter(t *testing.T) {
	const users = "pods --all-namespaces"
	const pv = "persistentvolumes cmotion-catalog"
	q, c := retainedFixture()
	pair, p, err := q.bindings(t.Context(), c)
	if err != nil || p == nil || p.Volume != "disk" || p.Node != "worker-a" || p.Version != "10" || p.Marker != "" ||
		pair == nil || pair[0] != pair[1] || pair[0].Claim.UID != p.Claim {
		t.Fatal(pair, p, err)
	}
	const pending = `{"metadata":{"name":"copy-aaaaaaaaaaaa","uid":"gated","namespace":"motion-runtime","resourceVersion":"123"},
"spec":{"runtimeClassName":"cmotion","nodeSelector":{"kubernetes.io/hostname":"worker-b"},
"schedulingGates":[{"name":"cmotion.blueteam.au/staged"}],"volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"cmotion-catalog"}}]},
"status":{"phase":"Pending"}}`
	c[users] = strings.TrimSuffix(c[users], "]}") + "," + pending + "]}"
	if _, _, err := q.bindings(t.Context(), c); err == nil {
		t.Fatal("unknown second consumer")
	}
	q.Pending = &Identity{Kind: "Pod", Name: "copy-aaaaaaaaaaaa", Namespace: q.Namespace, UID: "gated", Version: "123"}
	if _, _, err := q.bindings(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	for i, mutate := range []func(*LocalPair, cluster){
		func(q *LocalPair, c cluster) { q.RetainClaim = false },
		func(q *LocalPair, c cluster) { q.Standby = "other" },
		func(q *LocalPair, c cluster) { q.Path = "/somewhere" },
		func(q *LocalPair, c cluster) { c[pv] = strings.ReplaceAll(c[pv], "worker-a", "worker-b") },
		func(q *LocalPair, c cluster) { c[pv] = strings.ReplaceAll(c[pv], `"10"`, `"12"`) },
		func(q *LocalPair, c cluster) { c[users] = strings.ReplaceAll(c[users], "staged", "changed") },
		func(q *LocalPair, c cluster) { c[users] = strings.ReplaceAll(c[users], "Pending", "Running") },
		func(q *LocalPair, c cluster) { c[users] = strings.ReplaceAll(c[users], "gated", "other") },
		func(q *LocalPair, c cluster) { c[users] = strings.ReplaceAll(c[users], "123", "124") },
		func(q *LocalPair, c cluster) { c["persistentvolumes"] = `{"items":[` + c[pv] + "," + c[pv] + "]}" },
		func(q *LocalPair, c cluster) { c["volumeattachments.storage.k8s.io"] = `{"items":[{}]}` },
	} {
		other := q
		copy := cluster{}
		for k, v := range c {
			copy[k] = v
		}
		mutate(&other, copy)
		if _, _, err := other.bindings(t.Context(), copy); err == nil {
			t.Fatal("unsafe single binding", i)
		}
	}
}
