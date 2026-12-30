package main

import "testing"

func retirementTrial() state {
	s := importedPod()
	s.Source.Container, s.SourceRuntime.CRI.Container = "redis", "redis"
	s.Kind = "Deployment"
	s.SubjectUID, s.Origin.ControllerUID = "deployment", "deployment"
	s.Origin.ParentUID = "replicaset"
	s.Control = &control{UID: "replicaset"}
	s.Sibling = &peerSample{}
	s.RetirementMode = "cri"
	s.OriginalConfig = &configuration{}
	return s
}

func TestRetirementGuard(t *testing.T) {
	s := retirementTrial()
	if !s.initialRetirement() {
		t.Fatal("missing eligible timing profile")
	}
	for _, change := range []func(*state){
		func(x *state) { x.RetirementMode = "unknown" },
		func(x *state) { x.Kind = "Pod" },
		func(x *state) { x.Origin = origin{} },
		func(x *state) { x.DirectCRI = false },
		func(x *state) { x.SourceRuntime.CRI.ID = dst.ID },
		func(x *state) { x.SourceRuntime.Tree.Count = 2 },
		func(x *state) { x.SourceRuntime.SystemdCgroup = true },
		func(x *state) { x.Storage = "nfs" },
		func(x *state) { x.OriginalConfig = nil },
		func(x *state) { x.ToEvictedMS = 10 },
		func(x *state) { x.Retirement = &retirement{} },
	} {
		n := s
		change(&n)
		if n.initialRetirement() {
			t.Fatal("unexpected retirement profile")
		}
	}
}

func TestRetirementAfterEvictionOnly(t *testing.T) {
	s := retirementTrial()
	s.Phase = "Evicting"
	s.Before = witness{Hostname: s.Origin.Hostname, RunID: s.Origin.RunID, ResidentSHA256: s.Origin.ResidentSHA256}
	s.Rounds = []layer{{Layer: "initial"}, {Layer: "delta"}, {Layer: "final"}}
	evicted := s
	evicted.Phase, evicted.DurationMs, evicted.ToEvictedMS = "Evicted", 150, 100
	r := evicted
	r.Phase, r.SourceRetired, r.DurationMs = "Reserved", true, 350
	r.Retirement = &retirement{UID: r.Source.UID, ID: r.Source.ID, Method: "cri", UntilGoneMS: 225, StopMS: 50}
	if !s.checkRetirement(evicted) || !evicted.checkRetirement(r) || s.checkRetirement(r) {
		t.Fatal("incorrect retirement boundary")
	}
	for _, edit := range []func(*state){
		func(x *state) { x.ToEvictedMS++ },
		func(x *state) { x.SourceRetired = false },
		func(x *state) { x.Retirement.UID = "changed" },
		func(x *state) { x.Retirement.ID = dst.ID },
		func(x *state) { x.Retirement.StopMS = 0 },
		func(x *state) { x.Retirement.StopMS = 140 },
		func(x *state) { x.Retirement.UntilGoneMS = 50 },
		func(x *state) { x.Retirement.Method = "kubelet" },
		func(x *state) { x.RetirementMode = "kubelet" },
		func(x *state) { x.Retirement = nil },
	} {
		n := r
		a := *r.Retirement
		n.Retirement = &a
		edit(&n)
		if evicted.checkRetirement(n) {
			t.Fatal("changed retirement evidence accepted")
		}
	}
	r.Retirement.Method, r.Retirement.StopMS = "recovery", 0
	if !evicted.checkRetirement(r) {
		t.Fatal("recovery must allow kubelet retirement")
	}
	r.Retirement.Method, r.RetirementMode, evicted.RetirementMode = "kubelet", "kubelet", "kubelet"
	if !evicted.checkRetirement(r) {
		t.Fatal("ordinary termination rejected")
	}
}
