package main

import (
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func observedService(name, svc string, uids ...string) plan.ServiceRoute {
	return plan.ServiceRoute{Service: plan.Identity{Kind: "Service", Name: name, Namespace: "motion-runtime", UID: svc, Version: "1"},
		Membership: plan.Membership(uids...), Configuration: tx, Families: []string{"IPv4"},
		Headless: strings.HasSuffix(name, "-headless"), Slices: 1, SelectedPods: len(uids), ReadyPods: len(uids)}
}

func standaloneRoutes(uid string) *plan.RoutePlan {
	return &plan.RoutePlan{Services: []plan.ServiceRoute{observedService("redis", "service", uid)}}
}

func TestBindServiceAtBothBoundaries(t *testing.T) {
	s := fresh()
	s.SourceRoutes = standaloneRoutes(src.UID)
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*plan.RoutePlan){
		func(v *plan.RoutePlan) { v.AdditionalServices++ },
		func(v *plan.RoutePlan) { v.Services = nil },
		func(v *plan.RoutePlan) { v.Services = append(v.Services, v.Services[0]) },
		func(v *plan.RoutePlan) { v.Services[0].Service.UID = "other" },
		func(v *plan.RoutePlan) { v.Services[0].Membership = plan.Membership("other") },
		func(v *plan.RoutePlan) { v.Services[0].Configuration = "" },
		func(v *plan.RoutePlan) { v.Services[0].Slices = 0 },
		func(v *plan.RoutePlan) { v.Services[0].ReadyPods = 0 },
		func(v *plan.RoutePlan) { v.Services[0].Blockers = []string{"unresolved"} },
	} {
		n := s
		n.SourceRoutes = standaloneRoutes(src.UID)
		edit(n.SourceRoutes)
		if n.start() == nil {
			t.Fatal("unexpected route accepted")
		}
	}
	n := s
	n.Phase = "Copying"
	n.FinalRoutes = standaloneRoutes(src.UID)
	if s.checkRoutes(n) {
		t.Fatal("premature receipt")
	}
	n.Phase = "RolledBack"
	if !s.checkRoutes(n) {
		t.Fatal("source should be available")
	}
	n.Phase = "Committed"
	n.Destination = dst
	if s.checkRoutes(n) {
		t.Fatal("stale source membership")
	}
	n.FinalRoutes = standaloneRoutes(dst.UID)
	n.FinalRoutes.Services[0].Service.Version = "5"
	if !s.checkRoutes(n) {
		t.Fatal("version changed without spec change")
	}
	n.FinalRoutes.Services[0].Configuration = strings.Repeat("d", 64)
	if s.checkRoutes(n) {
		t.Fatal("different final configuration")
	}
	n.FinalRoutes = nil
	if s.checkRoutes(n) {
		t.Fatal("missing final receipt")
	}
}

func TestEvacuationRecognizesMovedSibling(t *testing.T) {
	row := func(peer string) *plan.RoutePlan {
		return &plan.RoutePlan{Services: []plan.ServiceRoute{
			observedService("store-peer", "member-svc", "second"),
			observedService("store-pool", "shared", "second", peer),
			observedService("store-headless", "set", "second", peer),
		}}
	}
	original, ok := routes(row("old"), "store-peer", "StatefulSet", "second", "member-svc", "shared", "old")
	if !ok {
		t.Fatal("bad source")
	}
	o := owner{Routes: original, Kind: "StatefulSet", SubjectUID: "subject", Task: task{UID: "second"}, Service: service{UID: "member-svc"}, Pool: service{UID: "shared"}}
	l := &ledger{Owners: map[string]owner{
		"store":      {SubjectUID: o.SubjectUID, Pool: o.Pool, Task: task{UID: "moved"}, Routes: &routing{}},
		"store-peer": o,
	}}
	e := evacuation{Queue: []member{{App: "store"}, {App: "store-peer", SourceUID: "second"}}, Completed: 1}
	p := plan.PodPlan{Identity: plan.Identity{UID: "second"}, Routes: row("moved")}
	for _, s := range p.Routes.Services {
		p.Services = append(p.Services, s.Service)
	}
	r := plan.Report{RoutesAudited: true, Pods: []plan.PodPlan{p}, Evacuation: &plan.Evacuation{
		Routes: &plan.NodeRoutes{SourceObservations: 3}, Remaining: []plan.Identity{p.Identity}}}
	check := func(ok bool) {
		t.Helper()
		if err := e.auditRoutes(l, r); (err == nil) != ok {
			t.Fatal(err)
		}
	}
	check(true)
	r.Pods[0].Routes = row("old")
	check(false)
	r.Pods[0].Routes = row("moved")
	r.Pods[0].Routes.Services[2].Service.UID = "replaced-headless"
	check(false)
	r.Pods[0].Routes = row("moved")
	r.Evacuation.Routes.Unmatched = 1
	check(false)
	r.Evacuation.Routes.Unmatched = 0
	r.Evacuation.Routes.SourceObservations = 2
	check(false)
	r.Evacuation.Routes.SourceObservations = 3
	r.RoutesAudited = false
	check(false)
	r.RoutesAudited = true
	r.Evacuation.Routes = nil
	check(false)
	e.Completed++
	r.Evacuation.Remaining = nil
	r.Pods = nil
	r.Evacuation.Routes = &plan.NodeRoutes{NoSourceReferences: true}
	check(true)
	r.Evacuation.Routes.SourceObservations = 1
	check(false)
	if original.PeerUID != "old" {
		t.Fatal("changed previous receipt")
	}
}
