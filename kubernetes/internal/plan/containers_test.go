package plan

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestPodQoSStatus(t *testing.T) {
	c := base()
	var list struct{ Items []pod }
	if err := json.Unmarshal([]byte(c["pods"]), &list); err != nil {
		t.Fatal(err)
	}
	for _, class := range []string{"BestEffort", "Burstable", "Guaranteed", "other"} {
		list.Items[0].Status.QoSClass = class
		raw, _ := json.Marshal(list)
		c["pods"] = string(raw)
		p := inspect(t, c, "pod/db-0").Pods[0]
		if class == "other" {
			if p.QoSClass != "" || !slices.Contains(p.Blockers, "unknown Pod QoS class") {
				t.Fatal("unrecognized status")
			}
		} else if p.QoSClass != class {
			t.Fatal(class, p.QoSClass)
		}
	}
}

func TestConcurrentResources(t *testing.T) {
	c := func(cpu, policy string) container {
		out := container{RestartPolicy: policy}
		out.Resources.Requests = map[string]string{"cpu": cpu}
		return out
	}
	var p pod
	p.Spec.Overhead = map[string]string{"cpu": "25m"}
	p.Spec.Containers = []container{c("200m", ""), c("300m", "")}
	check := func(want string) {
		t.Helper()
		n, ok := total([]pod{p}, "cpu")
		if want == "" && ok || want != "" && (!ok || units(n) != want) {
			t.Fatal(n, ok, want)
		}
	}
	p.Spec.InitContainers = []container{c("100m", "Always"), c("800m", ""), c("200m", "Always")}
	check("0.925") // 100 + 800 during initialization, then 500 + 300
	p.Spec.InitContainers[1] = c("75m", "")
	check("0.825")
	p.Spec.InitContainers = append(p.Spec.InitContainers, c("800m", ""))
	check("1.125")
	p.Spec.InitContainers[0] = c("unknown", "Always")
	check("")
	p.Spec.Resources.Requests = map[string]string{"cpu": "1200m"}
	check("1.225")
}

func TestPlanRunningSidecarByName(t *testing.T) {
	c := base()
	var list struct{ Items []pod }
	if err := json.Unmarshal([]byte(c["pods"]), &list); err != nil {
		t.Fatal(err)
	}
	p := &list.Items[0]
	init := p.Spec.Containers[0]
	init.Name, init.RestartPolicy = "proxy", "Always"
	st := p.Status.ContainerStatuses[0]
	st.Name, st.ContainerID = "proxy", "containerd://other"
	p.Spec.InitContainers = []container{init}
	p.Status.InitContainerStatuses = []containerStatus{st}
	view := func() PodPlan {
		raw, _ := json.Marshal(list)
		c["pods"] = string(raw)
		return inspect(t, c, "pod/db-0").Pods[0]
	}
	r := view()
	if len(r.Containers) != 2 || r.Containers[0].Role != "sidecar" || !r.Containers[0].Ready ||
		r.Containers[1].Role != "app" || len(r.Blockers) != 1 || !strings.Contains(r.Blockers[0], "coordinated") {
		t.Fatal(r)
	}
	p.Status.InitContainerStatuses[0].RestartCount = 1
	if len(view().Blockers) < 2 {
		t.Fatal("missed restarted sidecar")
	}
	p.Spec.InitContainers[0].RestartPolicy = ""
	if !slices.Contains(view().Blockers, "ordinary init containers may repeat initialization") {
		t.Fatal("ordinary init container treated as a running sidecar")
	}
	p.Spec.InitContainers = nil
	p.Status.InitContainerStatuses = nil
	init.RestartPolicy = ""
	p.Spec.Containers = append(p.Spec.Containers, init)
	p.Status.ContainerStatuses = []containerStatus{st, p.Status.ContainerStatuses[0]}
	if r := view(); len(r.Blockers) != 1 || r.Containers[1].Role != "app" {
		t.Fatal("status array order changed the plan", r)
	}
	p.Status.ContainerStatuses[0].ContainerID = p.Status.ContainerStatuses[1].ContainerID
	if !slices.Contains(view().Blockers, "ambiguous container identity") {
		t.Fatal("accepted duplicate task")
	}
}
