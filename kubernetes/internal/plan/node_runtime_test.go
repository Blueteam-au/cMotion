package plan

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

const sourceID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
const sourceBoot = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
const sourcePod = "cccccccc-cccc-cccc-cccc-cccccccccccc"

func runtimeInventory(t *testing.T, c cluster, objects cristatus.Objects) Report {
	t.Helper()
	proof, err := cristatus.NewInventory("a", sourceID, sourceBoot, "2.1.4", objects, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Resource: "node/a", To: "b", AllNamespaces: true, NodeRuntime: &proof}
	r, err := Inspect(t.Context(), c, opts)
	if err != nil || r.Executable || r.Evacuation == nil || r.Evacuation.Runtime == nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(r)
	for _, key := range []string{proof.Boot, proof.Checksum, strings.Repeat("1", 64), cristatus.PodKey(sourcePod, "app", "db-0")} {
		if strings.Contains(string(raw), key) {
			t.Fatal("runtime identity leaked into plan")
		}
	}
	return r
}

func TestSourceNodeRuntime(t *testing.T) {
	c := base()
	for _, k := range []string{"pods", "services", "poddisruptionbudgets.policy"} {
		c[k+" --all-namespaces"] = c[k]
	}
	c["nodes a"] = strings.NewReplacer("uid-a", sourceID, `"status":{`, `"spec":{"unschedulable":true},"status":{`,
		`"nodeInfo":{`, `"nodeInfo":{"bootID":"`+sourceBoot+`",`).Replace(c["nodes a"])
	list := "pods --all-namespaces"
	c[list] = strings.NewReplacer(`"uid":"pod"`, `"uid":"`+sourcePod+`"`, "containerd://id", "containerd://"+strings.Repeat("1", 64)).Replace(c[list])
	box := cristatus.SandboxRef{ID: strings.Repeat("2", 64), Pod: cristatus.PodKey(sourcePod, "app", "db-0"), Ready: true}
	task := cristatus.ContainerRef{ID: cristatus.RuntimeKey(strings.Repeat("1", 64)), Sandbox: box.ID, Pod: box.Pod,
		Container: cristatus.ContainerKey("db"), State: "running"}
	empty := cristatus.Objects{Sandboxes: []cristatus.SandboxRef{}, Containers: []cristatus.ContainerRef{}}
	complete := func() cristatus.Objects {
		return cristatus.Objects{Sandboxes: []cristatus.SandboxRef{box}, Containers: []cristatus.ContainerRef{task}}
	}
	r := runtimeInventory(t, c, complete())
	if r.Evacuation.InventoryClear || !r.Evacuation.Runtime.Accounted(1, 0, time.Now()) {
		t.Fatal(r.Evacuation.Runtime)
	}
	for i, edit := range []func(*cristatus.Objects){
		func(o *cristatus.Objects) { o.Containers[0].Sandbox = strings.Repeat("3", 64) },
		func(o *cristatus.Objects) { o.Containers[0].Container = cristatus.ContainerKey("sidecar") },
		func(o *cristatus.Objects) { o.Containers[0].State = "unknown" },
		func(o *cristatus.Objects) { o.Containers[0].Attempt++ },
		func(o *cristatus.Objects) { o.Containers[0].State = "created" },
		func(o *cristatus.Objects) { o.Sandboxes[0].Ready = false },
		func(o *cristatus.Objects) { o.Sandboxes[0].Pod = strings.Repeat("a", 64) },
		func(o *cristatus.Objects) { o.Containers[0].Pod = strings.Repeat("a", 64) },
		func(o *cristatus.Objects) { o.Sandboxes = o.Sandboxes[:0] },
		func(o *cristatus.Objects) { o.Containers = o.Containers[:0] },
		func(o *cristatus.Objects) {
			extra := box
			extra.ID = strings.Repeat("3", 64)
			o.Sandboxes = append(o.Sandboxes, extra)
		},
	} {
		o := complete()
		edit(&o)
		a := runtimeInventory(t, c, o)
		if a.Evacuation.Runtime.Accounted(1, 0, time.Now()) || len(a.Blockers) == 0 {
			t.Fatal(i, a)
		}
	}
	c[list] = strings.Replace(c[list], `"phase":"Running"`, `"phase":"Succeeded"`, 1)
	if r := runtimeInventory(t, c, complete()); r.Evacuation.InventoryClear || r.Evacuation.Runtime.Unmatched != 2 {
		t.Fatal("live task under terminal Pod")
	}
	c[list] = `{"items":[]}`
	if !runtimeInventory(t, c, empty).Evacuation.InventoryClear {
		t.Fatal("failed empty source check")
	}
	for _, o := range []cristatus.Objects{complete(), {Sandboxes: complete().Sandboxes, Containers: empty.Containers},
		{Sandboxes: empty.Sandboxes, Containers: complete().Containers}} {
		e := runtimeInventory(t, c, o).Evacuation
		if e.InventoryClear || e.Runtime.Unmatched == 0 {
			t.Fatal("unmatched runtime objects ignored")
		}
	}
	stopped := complete()
	stopped.Sandboxes[0].Ready = false
	stopped.Containers[0].State = "exited"
	e := runtimeInventory(t, c, stopped).Evacuation
	if e.InventoryClear || e.Runtime.Stopped != 1 || e.Runtime.Exited != 1 || e.Runtime.Running != 0 || e.Runtime.NoResidual {
		t.Fatal("inactive runtime entries allowed final clearance")
	}
	sample, _ := cristatus.NewInventory("a", sourceID, sourcePod, "2.1.4", empty, time.Now())
	opt := Options{Resource: "node/a", To: "b", AllNamespaces: true, NodeRuntime: &sample}
	if _, err := Inspect(t.Context(), c, opt); err == nil {
		t.Fatal("boot mismatch")
	}
	opt.AllNamespaces = false
	opt.Namespace = "app"
	if opt.Validate() == nil {
		t.Fatal("namespace-scoped runtime evidence")
	}
}
