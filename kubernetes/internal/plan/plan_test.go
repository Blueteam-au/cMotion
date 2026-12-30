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

type cluster map[string]string

func (c cluster) Resource(_ context.Context, in, dst any, args ...string) error {
	if in != nil || len(args) < 2 || args[0] != "get" {
		panic("attempted a write")
	}
	key := strings.Join(args[1:], " ")
	raw, ok := c[key]
	if !ok {
		return fmt.Errorf("%s: %w", key, errForbidden)
	}
	return json.Unmarshal([]byte(raw), dst)
}

var errForbidden = errors.New("forbidden")

func base() cluster {
	c := cluster{
		"pods": `{"items":[{"metadata":{"name":"db-0","namespace":"app","uid":"pod","resourceVersion":"4","labels":{"app":"db"}},
	"spec":{"nodeName":"a","restartPolicy":"Never","containers":[{"name":"db","image":"db@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","securityContext":{"runAsUser":999,"runAsGroup":999,"readOnlyRootFilesystem":true,"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}},"env":[{"name":"PRIVATE","value":"dont-print"}]}]},
	"status":{"phase":"Running","podIP":"1.2.3.4","conditions":[{"type":"Ready","status":"True"}],
	"containerStatuses":[{"name":"db","containerID":"containerd://id","imageID":"digest","ready":true,"state":{"running":{}}}]}}]}`,
		"services":                    `{"items":[{"metadata":{"name":"database"},"spec":{"selector":{"app":"db"}}}]}`,
		"poddisruptionbudgets.policy": `{"items":[]}`,
	}
	for _, n := range []string{"a", "b"} {
		c["nodes "+n] = fmt.Sprintf(`{"metadata":{"name":"%s","uid":"uid-%s","labels":{"zone":"east","size":"8"}},"status":{"conditions":[{"type":"Ready","status":"True"}],"nodeInfo":{"architecture":"arm64","operatingSystem":"linux","containerRuntimeVersion":"containerd://2.1.4","kernelVersion":"6.10","kubeletVersion":"1.34"}}}`, n, n)
	}
	return c
}
func inspect(t *testing.T, c cluster, resource string) Report {
	t.Helper()
	r, err := Inspect(context.Background(), c, Options{Namespace: "app", Resource: resource, To: "b", Snapshots: true})
	if err != nil || r.Executable || len(r.Pods) != 1 {
		t.Fatalf("%+v %v", r, err)
	}
	raw, _ := json.Marshal(r)
	if strings.Contains(string(raw), "dont-print") {
		t.Fatal("report leaked private data")
	}
	return r
}
func TestInspectReadOnly(t *testing.T) {
	c := base()
	if r := inspect(t, c, "pod/db-0"); len(r.Pods[0].Blockers) != 0 || len(r.Pods[0].Services) != 0 {
		t.Fatal(r)
	}
	for _, k := range []string{"pods", "services", "poddisruptionbudgets.policy"} {
		c[k+" --all-namespaces"] = c[k]
		delete(c, k)
	}
	opt := Options{Resource: "node/a", To: "b", AllNamespaces: true}
	if r, err := Inspect(context.Background(), c, opt); err != nil || r.Scope != "all namespaces" || len(r.Pods) != 1 {
		t.Fatal(r, err)
	}
	delete(c, "poddisruptionbudgets.policy --all-namespaces")
	if _, err := Inspect(context.Background(), c, opt); !errors.Is(err, errForbidden) {
		t.Fatal(err)
	}
}

func TestControllerChain(t *testing.T) {
	c := base()
	c["pods"] = strings.Replace(c["pods"], `"labels"`, `"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"rs","uid":"r","controller":true}],"labels"`, 1)
	c["pods"] = strings.Replace(c["pods"], `"labels":{`, `"labels":{"pod-template-hash":"rev",`, 1)
	const suffix = `"spec":{"selector":{"matchLabels":{"app":"db"}},"replicas":1},"status":{"replicas":1,"readyReplicas":1,"updatedReplicas":1,"availableReplicas":1}}]}`
	c["replicasets.apps"] = `{"items":[{"metadata":{"namespace":"app","name":"rs","uid":"r","labels":{"pod-template-hash":"rev"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"dep","controller":true,"uid":"d"}]},` + suffix
	c["deployments.apps"] = `{"items":[{"metadata":{"namespace":"app","name":"dep","uid":"d"},` + suffix
	r := inspect(t, c, "deployment/dep").Pods[0]
	if len(r.Owners) != 2 || r.Owners[1].UID != "d" || len(r.Blockers) != 1 {
		t.Fatal(r)
	}
	c["replicasets.apps"] = strings.Replace(c["replicasets.apps"], `"uid":"r"`, `"uid":"new"`, 1)
	if r = inspect(t, c, "deployment/dep").Pods[0]; !slices.Contains(r.Blockers, "ReplicaSet ownership, selector or generation is stale") {
		t.Fatal(r)
	}
}

func TestStatefulRevisionAndBudget(t *testing.T) {
	c := base()
	c["pods"] = strings.Replace(c["pods"], `"labels":{`, `"ownerReferences":[{"apiVersion":"apps/v1","kind":"StatefulSet","name":"db","uid":"s","controller":true}],"labels":{"statefulset.kubernetes.io/pod-name":"db-0","apps.kubernetes.io/pod-index":"0","controller-revision-hash":"v1",`, 1)
	c["statefulsets.apps"] = `{"items":[{"metadata":{"namespace":"app","name":"db","uid":"s"},"spec":{"replicas":1,"serviceName":"db","selector":{"matchLabels":{"app":"db"}}},"status":{"currentRevision":"v1","updateRevision":"v1","replicas":1,"readyReplicas":1,"availableReplicas":1}}]}`
	c["poddisruptionbudgets.policy"] = `{"items":[{"metadata":{"name":"one","uid":"1","namespace":"app"},"spec":{"selector":{}},"status":{"disruptionsAllowed":1}},{"metadata":{"name":"two","uid":"2","namespace":"app","generation":3},"spec":{"selector":{"matchExpressions":[{"key":"app","operator":"In","values":["db"]}]}},"status":{"disruptionsAllowed":1,"observedGeneration":2}},{"metadata":{"namespace":"app"},"spec":{"selector":null}}]}`
	r := inspect(t, c, "statefulset/db").Pods[0]
	if r.Ordinal == nil || *r.Ordinal != 0 || len(r.Budgets) != 2 || !slices.Contains(r.Blockers, "overlapping disruption budgets") || !slices.Contains(r.Blockers, "disruption budget stale or exhausted: two") {
		t.Fatal(r)
	}
	c["statefulsets.apps"] = strings.Replace(c["statefulsets.apps"], `"replicas":1`, `"ordinals":{"start":1},"replicas":1`, 1)
	if r = inspect(t, c, "statefulset/db").Pods[0]; r.Ordinal != nil {
		t.Fatal(r)
	}
}

func withCSI() cluster {
	c := base()
	c["pods"] = strings.Replace(c["pods"], `"containers"`, `"volumes":[{"name":"v","persistentVolumeClaim":{"claimName":"data"}}],"containers"`, 1)
	c["persistentvolumeclaims"] = `{"items":[{"metadata":{"namespace":"app","name":"data","uid":"c"},
    "spec":{"volumeName":"disk","volumeMode":"Filesystem","accessModes":["ReadWriteOncePod"],"resources":{"requests":{"storage":"1024Mi"}}},
    "status":{"phase":"Bound","capacity":{"storage":"1024Mi"},"accessModes":["ReadWriteOncePod"]}}]}`
	c["persistentvolumes disk"] = `{"metadata":{"name":"disk","uid":"pv"},"spec":{"capacity":{"storage":"1Gi"},"csi":{"driver":"disk.csi","volumeHandle":"dont-print"},"claimRef":{"name":"data","namespace":"app","uid":"c"},"accessModes":["ReadWriteOncePod"],"volumeMode":"Filesystem","nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"zone","operator":"In","values":["east"]}]}]}}},"status":{"phase":"Bound"}}`
	c["csidrivers.storage.k8s.io"] = `{"items":[{"metadata":{"name":"disk.csi","uid":"d"},"spec":{}}]}`
	c["csinodes.storage.k8s.io"] = `{"items":[{"metadata":{"name":"a","uid":"reg-a"},"spec":{"drivers":[{"name":"disk.csi","nodeID":"a"}]}},{"metadata":{"name":"b","uid":"reg-b"},"spec":{"drivers":[{"name":"disk.csi","nodeID":"b"}]}}]}`
	c["volumeattachments.storage.k8s.io"] = `{"items":[{"metadata":{"name":"attach","uid":"va"},"spec":{"nodeName":"a","source":{"persistentVolumeName":"disk"},"attacher":"disk.csi"},"status":{"attached":true}}]}`
	c["volumesnapshotclasses.snapshot.storage.k8s.io"] = `{"items":[{"metadata":{"name":"snap"},"driver":"disk.csi"},{"metadata":{"name":"wrong"},"driver":"other"}]}`
	return c
}

func TestCSI(t *testing.T) {
	c := withCSI()
	vol := func() VolumePlan { return inspect(t, c, "pod/db-0").Pods[0].Volumes[0] }
	v := vol()
	if v.Strategy != "detach-reattach" || len(v.Blockers) != 1 || !slices.Equal(v.SnapshotClasses, []string{"snap"}) {
		t.Fatal(v)
	}
	c["pods"] = strings.TrimSuffix(c["pods"], "]}") + `,{"metadata":{"namespace":"app","name":"competitor","uid":"pod2"},"spec":{"nodeName":"a","volumes":[{"persistentVolumeClaim":{"claimName":"data"}}]}}]}`
	c["nodes b"] = strings.Replace(c["nodes b"], "east", "west", 1)
	c["volumeattachments.storage.k8s.io"] = strings.Replace(c["volumeattachments.storage.k8s.io"], `"nodeName":"a"`, `"nodeName":"b"`, 1)
	if v = vol(); len(v.OtherConsumers) != 1 || len(v.Blockers) != 4 {
		t.Fatal(v)
	}
	c["persistentvolumes disk"] = strings.Replace(c["persistentvolumes disk"], `"uid":"c"`, `"uid":"wrong"`, 1)
	if v = vol(); v.Strategy != "unsupported" {
		t.Fatal(v)
	}
	delete(c, "volumeattachments.storage.k8s.io")
	if _, err := Inspect(context.Background(), c, Options{Resource: "pod/db-0", Namespace: "app", To: "b"}); !errors.Is(err, errForbidden) {
		t.Fatal(err)
	}
}

func TestTerminalClaimantWithPendingCleanup(t *testing.T) {
	for _, tc := range []struct {
		meta string
		want int
	}{
		{`"uid":"finished"`, 0},
		{`"uid":"terminating","deletionTimestamp":"now"`, 1},
		{`"uid":"pending","finalizers":["example.org/release"]`, 1},
		{`"uid":""`, 1},
	} {
		c := withCSI()
		c["pods"] = strings.TrimSuffix(c["pods"], "]}") + `,{"metadata":{"namespace":"app","name":"other",` + tc.meta +
			`},"status":{"phase":"Failed"},"spec":{"volumes":[{"persistentVolumeClaim":{"claimName":"data"}}]}}]}`
		v := inspect(t, c, "pod/db-0").Pods[0].Volumes[0]
		if len(v.OtherConsumers) != tc.want {
			t.Fatalf("%s: %+v", tc.meta, v)
		}
	}
}

func TestPlacementAndSelectors(t *testing.T) {
	c := base()
	c["nodes b"] = strings.Replace(c["nodes b"], `"status":{`, `"spec":{"taints":[{"key":"maintenance","effect":"NoSchedule"}]},"status":{`, 1)
	c["pods"] = strings.Replace(c["pods"], `"nodeName":"a"`, `"nodeName":"a","nodeSelector":{"zone":"west"}`, 1)
	if p := inspect(t, c, "pod/db-0").Pods[0]; len(p.Blockers) != 2 {
		t.Fatal(p)
	}
	for _, tt := range []struct {
		op    string
		value string
		want  bool
	}{
		{"In", "east", true}, {"NotIn", "east", false}, {"Gt", "7", false}, {"Exists", "", true}, {"DoesNotExist", "", false}, {"unknown", "", false},
	} {
		if requirements([]requirement{{"zone", tt.op, []string{tt.value}}}, map[string]string{"zone": "east"}) != tt.want {
			t.Error(tt)
		}
	}
	if matches(&selector{MatchLabels: map[string]string{"missing": ""}}, nil) {
		t.Fatal("absent label matched empty value")
	}
	if accepts(&terms{}, node{}) {
		t.Fatal("empty required selector matched")
	}
}

func TestDaemonSetIdentityAndRuntimePolicy(t *testing.T) {
	c := base()
	c["pods"] = strings.Replace(c["pods"], `"labels":{`, `"ownerReferences":[{"apiVersion":"apps/v1","kind":"DaemonSet","name":"agent","uid":"ds","controller":true}],"labels":{`, 1)
	c["daemonsets.apps"] = `{"items":[{"metadata":{"name":"agent","namespace":"app","uid":"ds"},"spec":{"selector":{"matchLabels":{"app":"db"}}}}]}`
	if r := inspect(t, c, "node/a").Pods[0]; r.Strategy != "retain-daemonset" {
		t.Fatal(r)
	}
	c["daemonsets.apps"] = strings.Replace(c["daemonsets.apps"], `"uid":"ds"`, `"uid":"new"`, 1)
	if r := inspect(t, c, "node/a").Pods[0]; r.Strategy == "retain-daemonset" || len(r.Blockers) == 0 {
		t.Fatal(r)
	}
	c = base()
	c["pods"] = strings.NewReplacer("@sha256:", ":tag", `"runAsUser":999`, `"runAsUser":0`).Replace(c["pods"])
	if r := inspect(t, c, "pod/db-0").Pods[0]; len(r.Blockers) != 2 {
		t.Fatal(r)
	}
}

func TestCapacity(t *testing.T) {
	for q, want := range map[string]string{"1Gi": "1073741824", "100m": "0.1", "500u": "0.0005", "1000n": "0.000001", "12e3": "12000", "2.25Mi": "2359296", "1": "1", "0": "0", "3E-2": "0.03", "1E": "1000000000000000000"} {
		got, ok := quantity(q)
		if !ok || units(got) != want {
			t.Errorf("%s: %v", q, got)
		}
	}
	for _, q := range []string{"-2", "4TB", "1e9999999999", "1/3", "oops"} {
		if _, ok := quantity(q); ok {
			t.Errorf("parsed %s", q)
		}
	}
	c := base()
	c["nodes b"] = strings.Replace(c["nodes b"], `"nodeInfo"`, `"allocatable":{"cpu":"1","memory":"1Gi","pods":"1"},"nodeInfo"`, 1)
	c["pods"] = strings.Replace(c["pods"], `"containers"`, `"resources":{"requests":{"cpu":"750m","memory":"256Mi"}},"overhead":{"cpu":"50m"},"containers"`, 1)
	c["pods"] = strings.TrimSuffix(c["pods"], "]}") + `,{"metadata":{"namespace":"app","name":"existing"},"spec":{"nodeName":"b","containers":[{"resources":{"requests":{"cpu":"500m","memory":"768Mi"}}}]}}]}`
	r := inspect(t, c, "node/a")
	if len(r.Capacity) != 3 || !r.Capacity[0].Exceeds || r.Capacity[0].IncomingRequests != "0.8" || r.Capacity[1].Exceeds || !r.Capacity[2].Exceeds {
		t.Fatal(r)
	}
}

func TestProviderStrategies(t *testing.T) {
	for _, tt := range []struct{ driver, mode, strategy, expected string }{
		{"ebs.csi.aws.com", "ReadWriteOnce", "detach-reattach", "EBS reuse requires workers in the same verified availability zone"},
		{"ebs.csi.eks.amazonaws.com", "ReadWriteOnce", "detach-reattach", "EBS reuse requires workers in the same verified availability zone"},
		{"rbd.csi.ceph.com", "ReadWriteOncePod", "detach-reattach", "require source unpublish and verified provider release before destination access"},
		{"cephfs.csi.ceph.com", "ReadWriteMany", "shared-reuse", "shared mount needs a backend-enforced exclusive writer fence"},
		{"nfs.csi.k8s.io", "ReadWriteOnce", "unpublish-republish", "require source unpublish and verified provider release before destination access"},
	} {
		c := withCSI()
		for k, v := range c {
			c[k] = strings.NewReplacer("disk.csi", tt.driver, "ReadWriteOncePod", tt.mode).Replace(v)
		}
		if tt.driver == "nfs.csi.k8s.io" || tt.driver == "cephfs.csi.ceph.com" {
			c["csidrivers.storage.k8s.io"] = strings.Replace(c["csidrivers.storage.k8s.io"], `"spec":{}`, `"spec":{"attachRequired":false}`, 1)
			c["volumeattachments.storage.k8s.io"] = `{"items":[]}`
		}
		v := inspect(t, c, "pod/db-0").Pods[0].Volumes[0]
		if v.Strategy != tt.strategy || !slices.Contains(v.Blockers, tt.expected) || len(v.Registrations) != 2 {
			t.Fatalf("%v: %+v", tt, v)
		}
	}
	c := withCSI()
	c["persistentvolumes disk"] = strings.Replace(c["persistentvolumes disk"], `"csi":{"driver":"disk.csi","volumeHandle":"dont-print"}`, `"local":{"path":"/dont-print"}`, 1)
	if v := inspect(t, c, "pod/db-0").Pods[0].Volumes[0]; v.Strategy != "local-replication" || len(v.Blockers) == 0 {
		t.Fatal(v)
	}
}

func TestAliasedCSIVolumesAndLimit(t *testing.T) {
	c := withCSI()
	original := c["persistentvolumes disk"]
	delete(c, "persistentvolumes disk")
	opts := Options{Resource: "pod/db-0", Namespace: "app", To: "b", AuditVolumes: true}
	if _, err := Inspect(context.Background(), c, opts); !errors.Is(err, errForbidden) {
		t.Fatal(err)
	}
	c["persistentvolumes"] = `{"items":[` + original + `,` + strings.NewReplacer(`"uid":"pv"`, `"uid":"other"`, `"name":"disk"`, `"name":"alias"`).Replace(original) + `]}`
	c["csinodes.storage.k8s.io"] = strings.Replace(c["csinodes.storage.k8s.io"], `"nodeID":"b"`, `"nodeID":"a","allocatable":{"count":1}`, 1)
	c["volumeattachments.storage.k8s.io"] = strings.TrimSuffix(c["volumeattachments.storage.k8s.io"], "]}") + `,{"metadata":{"name":"other"},"spec":{"attacher":"disk.csi","nodeName":"b","source":{"persistentVolumeName":"busy"}}}]}`
	r, err := Inspect(context.Background(), c, opts)
	if err != nil {
		t.Fatal(err)
	}
	v := r.Pods[0].Volumes[0]
	if !v.AliasesAudited || len(v.Aliases) != 1 || v.Aliases[0].Name != "alias" || !slices.Contains(v.Blockers, "workers share a CSI node identity") {
		t.Fatal(v)
	}
	if len(r.DriverCapacity) != 1 || !r.DriverCapacity[0].Exceeds || r.DriverCapacity[0].Incoming != 1 || r.DriverCapacity[0].Visible != 1 {
		t.Fatal(r.DriverCapacity)
	}
	raw, _ := json.Marshal(r)
	if strings.Contains(string(raw), "dont-print") {
		t.Fatal("report leaked a volume handle")
	}
}

func TestReadinessAdmission(t *testing.T) {
	c := base()
	c["pods"] = strings.NewReplacer(`"restartPolicy"`, `"runtimeClassName":"cmotion","readinessGates":[{"conditionType":"cmotion.blueteam.au/Verified"}],"restartPolicy"`,
		`"conditions":[`, `"conditions":[{"type":"cmotion.blueteam.au/Verified","status":"True"},`).Replace(c["pods"])
	if p := inspect(t, c, "pod/db-0").Pods[0]; len(p.Blockers) != 1 {
		t.Fatal(p)
	}
	c["pods"] = strings.Replace(c["pods"], `"status":"True"`, `"status":"False"`, 1)
	if p := inspect(t, c, "pod/db-0").Pods[0]; !slices.Contains(p.Blockers, "unknown or unsatisfied readiness gate") {
		t.Fatal(p)
	}
}

func TestEvacuationRequiresCompleteCordon(t *testing.T) {
	c := base()
	c["nodes a"] = strings.Replace(c["nodes a"], `"status":{`, `"spec":{"unschedulable":true},"status":{`, 1)
	c["pods"] = `{"items":[]}`
	opts := Options{Resource: "node/a", To: "b", Namespace: "app"}
	r, err := Inspect(context.Background(), c, opts)
	if err != nil || r.Evacuation.InventoryClear || !r.Evacuation.Cordoned || r.Evacuation.WholeNode {
		t.Fatal(r, err)
	}
	for _, k := range []string{"pods", "services", "poddisruptionbudgets.policy"} {
		c[k+" --all-namespaces"] = c[k]
	}
	opts.Namespace = ""
	opts.AllNamespaces = true
	r, err = Inspect(context.Background(), c, opts)
	if err != nil || !r.Evacuation.InventoryClear || r.Executable {
		t.Fatal(r, err)
	}
	c["pods --all-namespaces"] = base()["pods"]
	r, err = Inspect(context.Background(), c, opts)
	if err != nil || r.Evacuation.InventoryClear || len(r.Evacuation.Remaining) != 1 {
		t.Fatal(r, err)
	}
	terminal := strings.Replace(c["pods --all-namespaces"], `"Running"`, `"Succeeded"`, 1)
	c["pods --all-namespaces"] = terminal
	r, err = Inspect(context.Background(), c, opts)
	if err != nil || !r.Evacuation.InventoryClear || len(r.Evacuation.Terminal) != 1 {
		t.Fatal(r, err)
	}
	for _, extra := range []string{`"deletionTimestamp":"now"`, `"finalizers":["example.org/cleanup"]`} {
		c["pods --all-namespaces"] = strings.Replace(terminal, `"metadata":{`, `"metadata":{`+extra+",", 1)
		r, err = Inspect(context.Background(), c, opts)
		if err != nil || r.Evacuation.InventoryClear || len(r.Evacuation.Remaining) != 1 {
			t.Fatal(r, err)
		}
	}
}

func TestTruncatedInventoryCannotClearWorker(t *testing.T) {
	for _, raw := range []string{`{}`, `{"items":null}`, `{"metadata":{"continue":"next"},"items":[]}`} {
		c := base()
		c["pods --all-namespaces"] = raw
		_, err := Inspect(context.Background(), c, Options{Resource: "node/a", To: "b", AllNamespaces: true})
		if err == nil || !strings.Contains(err.Error(), "incomplete list") {
			t.Fatal(raw, err)
		}
	}
}
