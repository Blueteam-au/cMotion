package plan

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

func earlyFixture(t *testing.T, stage string) (Handoff, cristatus.WaitingSandbox, routeView) {
	t.Helper()
	h, v := handoffFixture(t, Select)
	a, b := &v.Pods.Items[0], &v.Pods.Items[1]
	a.Spec.RestartPolicy, b.Spec.RestartPolicy = "Always", "Always"
	c := h.Destination.Identity
	w := cristatus.WaitingSandbox{Scope: cristatus.PodScope{UID: c.UID, ID: c.ID, Sandbox: c.Sandbox, State: "waiting", RuntimeVersion: c.RuntimeVersion, Endpoint: strings.Repeat("e", 64)}, Namespace: c.Namespace, Name: c.Name, Handler: c.Handler, IP: c.IP}
	es := &v.Slices.Items[0]
	if stage != BeforeEviction {
		v.Pods.Items = v.Pods.Items[1:]
		es.Endpoints = es.Endpoints[1:]
	}
	switch stage {
	case BeforeEviction, AfterRetirement:
		h.Destination.Identity = cristatus.Identity{}
		b.Status.Phase = "Pending"
		b.Status.ContainerStatuses = nil
		b.Status.Conditions[1].Status = "False"
	case AfterReadiness:
		*b = routeContainer(t, h.Destination, true)
		b.Spec.RestartPolicy = "Always"
		yes := true
		es.Endpoints[0].Conditions.Ready = &yes
		es.Endpoints[0].Conditions.Serving = &yes
	}
	return h, w, v
}

func TestReservationRoutes(t *testing.T) {
	for _, stage := range []string{BeforeEviction, AfterRetirement, BeforeReadiness, AfterReadiness} {
		h, w, v := earlyFixture(t, stage)
		raw, _ := json.Marshal(v)
		got, err := h.InspectReservation(stage, w, raw)
		expected := map[string]string{BeforeEviction: h.Source.Identity.UID, AfterReadiness: w.Scope.UID}[stage]
		if err != nil || got.Service != h.Primary.Service || got.Configuration != h.Primary.Configuration ||
			got.Stage != stage || got.ReadyUID != expected || got.DestinationUID != w.Scope.UID || got.SelectorTerms != 2 {
			t.Fatal(stage, got, err)
		}
		result, _ := json.Marshal(got)
		for _, item := range []string{w.IP, w.Name, w.Scope.ID, "east", "worker", "private"} {
			if strings.Contains(string(result), item) {
				t.Fatal("disclosed private session fields", stage)
			}
		}
		for _, other := range []string{BeforeEviction, AfterRetirement, BeforeReadiness, AfterReadiness, Select, Retired} {
			if stage != other {
				if _, err := h.InspectReservation(other, w, raw); err == nil {
					t.Fatal("accepted wrong stage", stage, other)
				}
			}
		}
	}
}

func TestReservationBeforePodIPPropagation(t *testing.T) {
	for _, stage := range []string{BeforeEviction, AfterRetirement} {
		h, w, v := earlyFixture(t, stage)
		candidate := &v.Pods.Items[len(v.Pods.Items)-1]
		candidate.Status.PodIP = ""
		candidate.Status.PodIPs = nil
		es := &v.Slices.Items[0]
		es.Endpoints = es.Endpoints[:len(es.Endpoints)-1]
		raw, _ := json.Marshal(v)
		if _, err := h.InspectReservation(stage, w, raw); err != nil {
			t.Fatal(stage, err)
		}
		other := *es
		other.Metadata.Labels = map[string]string{serviceLabel: "other"}
		other.Endpoints = []endpoint{{Addresses: []string{w.IP}}}
		v.Slices.Items = append(v.Slices.Items, other)
		raw, _ = json.Marshal(v)
		if _, err := h.InspectReservation(stage, w, raw); err == nil {
			t.Fatal("overlooked sandbox address before kubelet published it")
		}
	}
}

func TestReservationWaitingContainerState(t *testing.T) {
	h, w, v := earlyFixture(t, BeforeEviction)
	dst := &v.Pods.Items[1]
	dst.Status.ContainerStatuses = []containerStatus{{Name: h.Source.Identity.Container}}
	st := &dst.Status.ContainerStatuses[0]
	check := func(allow bool) {
		t.Helper()
		raw, _ := json.Marshal(v)
		if _, err := h.InspectReservation(BeforeEviction, w, raw); (err == nil) != allow {
			t.Fatal("unexpected pending container state", allow)
		}
	}
	check(false)
	st.State.Waiting = &struct{}{}
	check(true)
	st.State.Terminated = &struct{}{}
	check(false)
	st.State.Waiting = nil
	check(false)
}

func TestReservationRouteConflict(t *testing.T) {
	for _, stage := range []string{BeforeEviction, AfterRetirement, BeforeReadiness, AfterReadiness} {
		for _, edit := range []func(*Handoff, *cristatus.WaitingSandbox, *routeView){
			func(_ *Handoff, w *cristatus.WaitingSandbox, _ *routeView) { w.IP = "10.9.1.2" },
			func(_ *Handoff, w *cristatus.WaitingSandbox, _ *routeView) { w.Scope.State = "active" },
			func(_ *Handoff, _ *cristatus.WaitingSandbox, v *routeView) { v.Services.Metadata.Continue = "more" },
			func(_ *Handoff, _ *cristatus.WaitingSandbox, v *routeView) {
				v.Services.Items[0].Spec.PublishNotReadyAddresses = true
			},
			func(_ *Handoff, _ *cristatus.WaitingSandbox, v *routeView) {
				v.Services.Items[0].Metadata.ResourceVersion = "18"
			},
			func(_ *Handoff, _ *cristatus.WaitingSandbox, v *routeView) { v.Slices.Items = nil },
			func(_ *Handoff, _ *cristatus.WaitingSandbox, v *routeView) {
				p := v.Pods.Items
				p[len(p)-1].Spec.RestartPolicy = "Never"
			},
			func(_ *Handoff, w *cristatus.WaitingSandbox, v *routeView) {
				s := v.Services.Items[0]
				s.Metadata.Name = "foreign"
				s.Metadata.UID = "extra"
				s.Spec.Selector = map[string]string{"site": "east"}
				v.Services.Items = append(v.Services.Items, s)
			},
			func(_ *Handoff, w *cristatus.WaitingSandbox, v *routeView) {
				es := v.Slices.Items[0]
				es.Metadata.Labels = map[string]string{serviceLabel: "secondary"}
				es.Endpoints = []endpoint{{Addresses: []string{w.IP}}}
				v.Slices.Items = append(v.Slices.Items, es)
			},
			func(_ *Handoff, _ *cristatus.WaitingSandbox, v *routeView) {
				e := v.Slices.Items[0].Endpoints
				other := !*e[len(e)-1].Conditions.Ready
				e[len(e)-1].Conditions.Ready = &other
			},
		} {
			h, w, v := earlyFixture(t, stage)
			edit(&h, &w, &v)
			raw, _ := json.Marshal(v)
			if _, err := h.InspectReservation(stage, w, raw); err == nil {
				t.Fatal("ignored conflict", stage)
			}
		}
	}
}
