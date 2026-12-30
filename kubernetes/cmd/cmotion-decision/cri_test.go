package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

func observedCRI(t task, uid, handler, letter string) (task, process) {
	t.UID, t.Image = uid, "docker.io/library/redis@sha256:"+tx
	p := process{Sandbox: strings.Repeat(letter, 64), PID: 1000, QoS: t.QoS}
	p.CRI = cristatus.Receipt{Identity: cristatus.Identity{UID: uid, ID: t.ID, Image: t.Image, Container: t.Container,
		Name: t.Name, IP: t.IP, Namespace: "motion-runtime", PID: p.PID, Sandbox: p.Sandbox, Handler: handler,
		RuntimeVersion: "v2.1.4-k3s2", RuntimeType: "io.containerd.runc.v2", StartedAt: 1798590123456789123}, MemoryBytes: 1, CPUNs: 2}
	return t, p
}

func TestCRITaskTransition(t *testing.T) {
	s := fresh()
	s.DirectCRI = true
	s.Source, s.SourceRuntime = observedCRI(src, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "", "e")
	s.SubjectUID = s.Source.UID
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*state){
		func(s *state) { s.SourceRuntime.CRI.Namespace = s.Namespace },
		func(s *state) { s.SourceRuntime.CRI.Handler = "unrelated" },
		func(s *state) { s.SourceRuntime.CRI.ID = dst.ID },
		func(s *state) { s.SourceRuntime.CRI.UID = "unknown" },
		func(s *state) { s.SourceRuntime.CRI.SandboxAttempt = 1 },
		func(s *state) { s.SourceRuntime.CRI.PID++ },
		func(s *state) { s.SourceRuntime.CRI = cristatus.Receipt{} },
		func(s *state) { s.DestinationRuntime.CRI = s.SourceRuntime.CRI },
		func(s *state) { s.DirectCRI = false },
	} {
		n := s
		change(&n)
		if n.initialCRI() {
			t.Fatal("accepted invalid source")
		}
	}
	n := s
	n.Phase = "Commit"
	n.Destination, n.DestinationRuntime = observedCRI(dst, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "cmotion", "f")
	if !s.checkCRI(n) {
		t.Fatal("rejected valid destination")
	}
	for _, change := range []func(*state){
		func(n *state) { n.DirectCRI = false },
		func(n *state) { n.Phase = "Restoring" },
		func(n *state) { n.SourceRuntime.CRI.StartedAt++ },
		func(n *state) { n.DestinationRuntime.CRI.Handler = "" },
		func(n *state) { n.DestinationRuntime.CRI.Attempt++ },
		func(n *state) { n.DestinationRuntime.CRI.IP = n.Source.IP },
		func(n *state) { n.DestinationRuntime.CRI.RuntimeVersion = "v2.1.5" },
		func(n *state) {
			n.DestinationRuntime.CRI.Sandbox = n.SourceRuntime.Sandbox
			n.DestinationRuntime.Sandbox = n.SourceRuntime.Sandbox
		},
		func(n *state) { n.DestinationRuntime.CRI = cristatus.Receipt{} },
	} {
		bad := n
		change(&bad)
		if s.checkCRI(bad) {
			t.Fatal("accepted invalid destination")
		}
	}
}

func TestCRIOwnerRestart(t *testing.T) {
	s := fresh()
	s.DirectCRI = true
	s.Source, s.SourceRuntime = observedCRI(src, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "cmotion", "e")
	s.SubjectUID = s.Source.UID
	previous := owner{CRI: s.SourceRuntime.CRI.Identity, Task: s.Source, Service: s.Service, Kind: s.Kind, Storage: s.Storage, SubjectUID: s.SubjectUID}
	record := func(s state) error {
		l := ledger{Owners: map[string]owner{s.App: previous}}
		raw, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		return l.record(raw)
	}
	s.SourceRuntime.CRI.CPUNs += 100
	s.SourceRuntime.CRI.MemoryBytes += 1000
	if err := record(s); err != nil {
		t.Fatal(err)
	}
	s.SourceRuntime.CRI.StartedAt++
	if err := record(s); err == nil {
		t.Fatal("ignored changed start time")
	}
	s.DirectCRI = false
	s.SourceRuntime.CRI = cristatus.Receipt{}
	if err := record(s); err == nil {
		t.Fatal("silently downgraded recorded owner")
	}
}
