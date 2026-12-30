package plan

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

func routeContainer(t *testing.T, r RouteTarget, live bool) pod {
	t.Helper()
	i := r.Identity
	status := "False"
	if live {
		status = "True"
	}
	raw := fmt.Sprintf(`{"metadata":{"name":%q,"uid":%q,"namespace":"app","resourceVersion":"1","labels":{"app":"db","site":"east"}},
        "spec":{"nodeName":%q,"runtimeClassName":%q,"restartPolicy":"Never","containers":[
            {"name":"worker","image":%q,"ports":[{"name":"private","protocol":"TCP","containerPort":4321}]}]},
        "status":{"phase":"Running","qosClass":"Burstable","podIP":%q,"podIPs":[{"ip":%q}],
            "conditions":[{"type":"Ready","status":%q},{"type":"ContainersReady","status":"True"}],
            "containerStatuses":[{"name":"worker","containerID":%q,"imageID":%q,"ready":true,"restartCount":0,
                "state":{"running":{"startedAt":%q}}}]}}`, i.Name, i.UID, r.Node, i.Handler, i.Image, i.IP, i.IP, status, "containerd://"+i.ID,
		i.Image, time.Unix(0, i.StartedAt).UTC().Format(time.RFC3339))
	var p pod
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatal(err)
	}
	if i.Handler == "cmotion" {
		p.Spec.ReadinessGates = []struct{ ConditionType string }{{replacement.Verified}}
		p.Metadata.Labels[replacement.Route] = i.Name
		if live {
			p.Status.Conditions = append(p.Status.Conditions, condition{replacement.Verified, "True"})
		}
	}
	return p
}

func inventoryList[T any](kind string, items ...T) resourceList[T] {
	l := resourceList[T]{APIVersion: "v1", Kind: kind, Items: items}
	l.Metadata.ResourceVersion = "100"
	return l
}

func handoffFixture(t *testing.T, stage string) (Handoff, routeView) {
	t.Helper()
	a := cristatus.Identity{UID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", Name: "db-0", Namespace: "app", IP: "1.2.3.4",
		ID: strings.Repeat("1", 64), Sandbox: strings.Repeat("2", 64), StartedAt: 1798590123456789123, PID: 104, Container: "worker",
		Image: "localhost/worker@sha256:" + strings.Repeat("3", 64), RuntimeVersion: "v2.1.4", RuntimeType: "io.containerd.runc.v2"}
	b := a
	b.UID, b.Name, b.IP, b.ID, b.Sandbox, b.Handler = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "copy-123456789abc", "10.8.0.6",
		strings.Repeat("4", 64), strings.Repeat("5", 64), "cmotion"
	var s service
	var es endpointSlice
	if json.Unmarshal([]byte(serviceRecord), &s) != nil || json.Unmarshal([]byte(sliceRecord), &es) != nil {
		t.Fatal("fixture")
	}
	s.Metadata.ResourceVersion = "13"
	s.Spec.Selector["site"] = "east"
	s.Spec.SessionAffinity, s.Spec.InternalTrafficPolicy = "None", "Cluster"
	h := Handoff{Source: RouteTarget{a, "a", "Burstable"}, Destination: RouteTarget{b, "b", "Burstable"}, SelectorTerms: 2, IP: s.Spec.ClusterIP,
		Primary: ServiceRoute{Service: ref("Service", s.Metadata), Membership: Membership(a.UID), Configuration: digestRoutes(s.Spec),
			Families: s.Spec.IPFamilies, Slices: 1, ReadyPods: 1, SelectedPods: 1}}
	live := stage == Serving || stage == Retired
	src, dst := routeContainer(t, h.Source, true), routeContainer(t, h.Destination, live)
	es.Endpoints[0].TargetRef.UID = a.UID
	other := es.Endpoints[0]
	other.NodeName, other.TargetRef.UID, other.TargetRef.Name, other.Addresses = "b", b.UID, b.Name, []string{b.IP}
	other.Conditions.Ready, other.Conditions.Serving = &live, &live
	if stage == Select {
		es.Endpoints = append(es.Endpoints, other)
	} else {
		s.Metadata.ResourceVersion = "15"
		s.Spec.Selector[replacement.Route] = b.Name
		es.Endpoints = []endpoint{other}
	}
	v := routeView{Pods: inventoryList("PodList", src, dst), Services: inventoryList("ServiceList", s), Slices: inventoryList("EndpointSliceList", es)}
	v.Slices.APIVersion = "discovery.k8s.io/v1"
	if stage == Retired {
		v.Pods.Items = v.Pods.Items[1:]
	}
	return h, v
}

func TestServiceHandoff(t *testing.T) {
	for _, stage := range []string{Select, Held, Serving, Retired} {
		h, v := handoffFixture(t, stage)
		raw, _ := json.Marshal(v)
		r, err := h.Inspect(stage, raw)
		if err != nil || r.Stage != stage || r.DestinationUID != h.Destination.Identity.UID || r.SelectorTerms != 2 ||
			r.ReadyUID != map[string]string{Select: h.Source.Identity.UID, Held: "", Serving: h.Destination.Identity.UID, Retired: h.Destination.Identity.UID}[stage] {
			t.Fatal(stage, r, err)
		}
		result, _ := json.Marshal(r)
		for _, key := range []string{"private", "east", replacement.Route, h.Source.Identity.IP, h.Destination.Identity.IP, h.Source.Identity.Image} {
			if strings.Contains(string(result), key) {
				t.Fatal("private observations escaped", stage)
			}
		}
		for _, other := range []string{"invalid", Select, Held, Serving, Retired} {
			if other == stage {
				continue
			}
			if _, err := h.Inspect(other, raw); err == nil {
				t.Fatal("accepted another stage", stage, other)
			}
		}
	}
}

func TestServiceHandoffConflicts(t *testing.T) {
	yes := true
	for i, damage := range []func(*routeView){
		func(v *routeView) { v.Pods.Metadata.Continue = "more" },
		func(v *routeView) { v.Slices.Metadata.ResourceVersion = "" },
		func(v *routeView) { v.Services.Metadata.RemainingItemCount = 1 },
		func(v *routeView) { v.Pods.Items[0].Metadata.Labels["added"] = "change" },
		func(v *routeView) { v.Pods.Items[1].Spec.NodeName = "elsewhere" },
		func(v *routeView) { v.Pods.Items[1].Status.ContainerStatuses[0].RestartCount++ },
		func(v *routeView) { v.Pods.Items[1].Status.Conditions[0].Status = "True" },
		func(v *routeView) { v.Pods.Items[1].Spec.ReadinessGates = nil },
		func(v *routeView) { v.Pods.Items[1].Metadata.Labels[replacement.Route] = "other" },
		func(v *routeView) { v.Pods.Items = append(v.Pods.Items, v.Pods.Items[1]) },
		func(v *routeView) { v.Services.Items[0].Spec.PublishNotReadyAddresses = true },
		func(v *routeView) { v.Services.Items[0].Spec.Ports[0].Port++ },
		func(v *routeView) { v.Services.Items[0].Metadata.ResourceVersion = "14" },
		func(v *routeView) { delete(v.Services.Items[0].Spec.Selector, "site") },
		func(v *routeView) {
			other := v.Services.Items[0]
			other.Metadata.UID, other.Metadata.Name = "extra", "competing"
			other.Spec.Selector = map[string]string{replacement.Route: v.Pods.Items[1].Metadata.Name}
			v.Services.Items = append(v.Services.Items, other)
		},
		func(v *routeView) { v.Slices.Items[0].Ports[0].Port++ },
		func(v *routeView) { v.Slices.Items[0].Endpoints[1].Conditions.Ready = &yes },
		func(v *routeView) { v.Slices.Items[0].Endpoints[1].Conditions.Serving = &yes },
		func(v *routeView) { v.Slices.Items[0].Endpoints[0].NodeName = "wrong" },
		func(v *routeView) { v.Slices.Items[0].Endpoints = v.Slices.Items[0].Endpoints[:1] },
		func(v *routeView) { v.Slices.Items[0].Endpoints[1].TargetRef.UID = "wrong" },
		func(v *routeView) {
			es := v.Slices.Items[0]
			es.Metadata.Labels = map[string]string{serviceLabel: "stale"}
			es.Endpoints = slices.Clone(es.Endpoints[1:])
			es.Endpoints[0].TargetRef.UID = "foreign"
			v.Slices.Items = append(v.Slices.Items, es)
		},
	} {
		h, v := handoffFixture(t, Select)
		damage(&v)
		raw, _ := json.Marshal(v)
		if r, err := h.Inspect(Select, raw); err == nil || r != (RouteObservation{}) {
			t.Fatal("accepted conflicting Service", i)
		}
	}
}
