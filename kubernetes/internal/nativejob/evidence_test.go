package nativejob

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func matched() (currentPod, Owner) {
	owner := Owner{Ref: Ref{"restored", identity(7)}, Containers: map[string]string{"cache": strings.Repeat("d", 64)}}
	var p currentPod
	p.Metadata.Name, p.Metadata.Namespace, p.Metadata.UID = owner.Name, Namespace, owner.UID
	p.Spec.NodeName, p.Spec.RuntimeClassName = "worker-b", "cmotion"
	p.Status.Phase = "Running"
	p.Status.Conditions = []condition{{"Ready", "True"}}
	c := containerStatus{Name: "cache", ContainerID: "containerd://" + owner.Containers["cache"], Ready: true}
	c.State.Running = &struct{}{}
	p.Status.ContainerStatuses = []containerStatus{c}
	return p, owner
}

func TestKubeletMustManageTheRecordedTask(t *testing.T) {
	p, o := matched()
	if !p.matches(o, "worker-b", true) {
		t.Fatal("invalid fixture")
	}
	for i, mutate := range []func(*currentPod){
		func(x *currentPod) { x.Metadata.UID = identity(8) },
		func(x *currentPod) { x.Metadata.Namespace = "default" },
		func(x *currentPod) { x.Spec.NodeName = "worker-a" },
		func(x *currentPod) { x.Spec.RuntimeClassName = "" },
		func(x *currentPod) { x.Status.Conditions = nil },
		func(x *currentPod) { x.Status.ContainerStatuses[0].Ready = false },
		func(x *currentPod) { x.Status.ContainerStatuses[0].RestartCount = 1 },
		func(x *currentPod) { x.Status.ContainerStatuses[0].State.Running = nil },
		func(x *currentPod) {
			x.Status.ContainerStatuses[0].ContainerID = "containerd://" + strings.Repeat("1", 64)
		},
		func(x *currentPod) { x.Status.EphemeralContainerStatuses = []containerStatus{{}} },
		func(x *currentPod) { x.Status.InitContainerStatuses = x.Status.ContainerStatuses },
		func(x *currentPod) {
			x.Metadata.OwnerReferences = append(x.Metadata.OwnerReferences, struct {
				Controller bool
				UID        string
			}{true, identity(13)})
		},
	} {
		x, _ := matched()
		mutate(&x)
		if x.matches(o, "worker-b", true) {
			t.Fatal(i)
		}
	}
	o.Containers["worker"] = strings.Repeat("a", 64)
	extra := p.Status.ContainerStatuses[0]
	extra.Name, extra.ContainerID = "worker", "containerd://"+o.Containers["worker"]
	p.Status.InitContainerStatuses = []containerStatus{extra}
	if !p.matches(o, "worker-b", true) {
		t.Fatal("restartable sidecar")
	}
	p.Status.InitContainerStatuses[0].RestartCount = 1
	if p.matches(o, "worker-b", true) {
		t.Fatal("sidecar restarted")
	}
}

type observations struct {
	nodes  []Ref
	pods   []currentPod
	marker string
}

func (a observations) Resource(ctx context.Context, _ any, out any, args ...string) error {
	var doc any
	switch args[1] {
	case "namespace":
		doc = map[string]any{"metadata": map[string]any{"name": Namespace, "uid": identity(3), "annotations": map[string]string{Marker: a.marker}}}
	case "runtimeclass.node.k8s.io":
		doc = map[string]any{"metadata": Ref{"cmotion", identity(4)}, "handler": "cmotion"}
	case "node":
		for _, worker := range a.nodes {
			if worker.Name == args[2] {
				doc = map[string]any{"metadata": worker, "status": map[string]any{"conditions": []condition{{"Ready", "True"}}}}
			}
		}
	case "pods":
		doc = map[string]any{"items": a.pods}
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}
func TestPublicationChecksOldAndNewUIDs(t *testing.T) {
	j := example()
	pod, owner := matched()
	a := observations{[]Ref{j.Spec.Source, j.Spec.Destination}, []currentPod{pod}, "isolated-v1"}
	p := Progress{Status: committed(), Owners: []Owner{owner}}
	if err := j.CheckOwners(t.Context(), a, p); err != nil {
		t.Fatal(err)
	}
	old, _ := matched()
	old.Metadata.UID = j.Spec.Members[0].UID
	a.pods = append(a.pods, old)
	if j.CheckOwners(t.Context(), a, p) == nil {
		t.Fatal("retired Pod still present")
	}
	a.pods = []currentPod{pod}
	a.nodes[1].UID = identity(8)
	if j.CheckOwners(t.Context(), a, p) == nil {
		t.Fatal("replacement worker")
	}
	a.nodes[1] = j.Spec.Destination
	a.marker = ""
	if j.CheckOwners(t.Context(), a, p) == nil {
		t.Fatal("unmarked namespace")
	}
}

func TestCheckFinalInventoryAgainBeforeStatus(t *testing.T) {
	s := example().Spec
	s.Action, s.Subject = "Evacuate", Subject{Kind: "Node", Ref: s.Source}
	driver := plan.Identity{Kind: "Pod", Name: "driver", UID: identity(15), Namespace: "kube-system"}
	controller := plan.Identity{Kind: "DaemonSet", Name: "csi", UID: identity(16), Namespace: driver.Namespace}
	retained := map[string]string{driver.UID: controller.UID}
	newReport := func() plan.Report {
		return plan.Report{Subject: plan.Identity{Kind: "Node", Name: s.Source.Name, UID: s.Source.UID},
			Destination: plan.Identity{Kind: "Node", Name: s.Destination.Name, UID: s.Destination.UID},
			Scope:       "all namespaces", Pods: []plan.PodPlan{{Identity: driver, From: s.Source.Name, FromUID: s.Source.UID,
				Strategy: "retain-daemonset", Owners: []plan.Identity{controller}}},
			Evacuation: &plan.Evacuation{Cordoned: true, WholeNode: true, InventoryClear: true,
				Remaining: []plan.Identity{}, Retained: []plan.Identity{driver},
				Storage: &plan.NodeStorage{NoReportedVolumes: true}, Routes: &plan.NodeRoutes{NoSourceReferences: true}}}
	}
	if !s.clear(newReport(), retained) || s.clear(newReport(), nil) {
		t.Fatal("could not distinguish an authorized driver")
	}
	for i, mutate := range []func(*plan.Report){
		func(r *plan.Report) { r.Evacuation.InventoryClear = false },
		func(r *plan.Report) { r.Evacuation = nil },
		func(r *plan.Report) { r.Evacuation.Cordoned = false },
		func(r *plan.Report) { r.Evacuation.Storage = nil },
		func(r *plan.Report) { r.Evacuation.Routes.NoSourceReferences = false },
		func(r *plan.Report) { r.Destination.UID = identity(17) },
		func(r *plan.Report) { r.Subject.UID = identity(18) },
		func(r *plan.Report) { r.Evacuation.Remaining = append(r.Evacuation.Remaining, driver) },
		func(r *plan.Report) { r.Evacuation.Terminal = append(r.Evacuation.Terminal, driver) },
		func(r *plan.Report) { r.Pods[0].Owners[0].UID = identity(19) },
		func(r *plan.Report) { r.Pods[0].UID = identity(20); r.Evacuation.Retained[0].UID = identity(20) },
		func(r *plan.Report) { r.Pods = append(r.Pods, r.Pods[0]) },
	} {
		r := newReport()
		mutate(&r)
		if s.clear(r, retained) {
			t.Fatal("unproven final clearance", i)
		}
	}
	r := newReport()
	r.Pods, r.Evacuation.Retained = nil, nil
	if !s.clear(r, nil) || s.clear(r, retained) {
		t.Fatal("could not distinguish a worker without retained workloads")
	}
}
