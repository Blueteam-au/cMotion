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
