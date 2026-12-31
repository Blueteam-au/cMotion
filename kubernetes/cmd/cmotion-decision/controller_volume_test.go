package main

import (
	"encoding/json"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"maps"
	"testing"
	"time"
)

func guestReading(t *testing.T, at time.Time, nodes []string, mutate func(*csistatus.Sample)) csistatus.Receipt {
	t.Helper()
	ids := []string{}
	for _, host := range nodes {
		ids = append(ids, csistatus.NodeID(host))
	}
	c := guestController()
	c.Publications = []csistatus.Publication{{Volume: csistatus.VolumeID(guestDiskHandle), CapacityBytes: guestCapacity, Nodes: ids}}
	r := csistatus.Sample{Driver: nativejob.DiskDriver, Version: csistatus.Version("0.1.0"), Controller: &c}
	if mutate != nil {
		mutate(&r)
	}
	got, err := csistatus.New(r, at)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func addGuestReadings(t *testing.T, s state, phase string, at time.Time) state {
	t.Helper()
	s.Phase = phase
	node, pod, needed := s.expectedMount()
	if !needed {
		t.Fatal("missing mount phase")
	}
	nodes := []string{}
	rows := []mountstate.Receipt{}
	for i, worker := range []string{"worker-a", "worker-b"} {
		entries := []mountstate.Entry{}
		if worker == node {
			nodes = append(nodes, worker)
			entries = append(entries, mountstate.Publication(mountstate.CSI, pod, nativejob.DiskVolume, true),
				mountstate.Stage(nativejob.DiskDriver, guestDiskHandle, true))
		}
		row, err := mountstate.New(worker, []string{creatorUID, webhookUID}[i], []string{bootA, bootB}[i], "mnt:[101]", entries, at)
		if err != nil {
			t.Fatal(err)
		}
		s.MountScope.Workers[worker] = row.WorkerKey()
		rows = append(rows, row)
	}
	s.MountChecks = maps.Clone(s.MountChecks)
	s.ControllerChecks = maps.Clone(s.ControllerChecks)
	s.MountChecks[phase] = rows
	s.ControllerChecks[phase] = guestReading(t, at.Add(time.Millisecond), nodes, nil)
	return s
}

func TestSelectedGuestControllerChecks(t *testing.T) {
	now := time.Now().Add(-45 * time.Second)
	s := stagedController()
	s.MountScope.Workers = map[string]string{}
	s.MountScope.AuditController = true
	s.Binding, _ = json.Marshal(s.CSISource.Binding)
	s.MountChecks = map[string][]mountstate.Receipt{}
	s.ControllerChecks = map[string]csistatus.Receipt{}
	s = addGuestReadings(t, s, "Preparing", now)
	if !s.beginMounts() {
		t.Fatal("complete published source refused")
	}
	for _, change := range []func(*csistatus.Sample){
		func(r *csistatus.Sample) { r.Driver = "displaced.csi.test" },
		func(r *csistatus.Sample) { r.Version = csistatus.Version("0.1.1") },
		func(r *csistatus.Sample) { r.Controller.Publications[0].Abnormal = true },
		func(r *csistatus.Sample) { r.Controller.Publications[0].Volume = csistatus.VolumeID("other") },
		func(r *csistatus.Sample) { r.Controller.Publications[0].CapacityBytes++ },
		func(r *csistatus.Sample) { r.Controller.Publications = nil },
		func(r *csistatus.Sample) { r.Controller.Publish = false },
		func(r *csistatus.Sample) { r.Controller.VolumeCondition = true },
	} {
		bad := s
		bad.ControllerChecks = map[string]csistatus.Receipt{"Preparing": guestReading(t, now, []string{s.Source.Node}, change)}
		if bad.beginMounts() {
			t.Fatal("controller drift accepted")
		}
	}
	for _, stamp := range []time.Time{now.Add(-time.Millisecond), now.Add(31 * time.Second), now.Add(-3 * time.Minute)} {
		bad := s
		bad.ControllerChecks = map[string]csistatus.Receipt{"Preparing": guestReading(t, stamp, []string{s.Source.Node}, nil)}
		if bad.beginMounts() {
			t.Fatal("stale controller sample")
		}
	}
	s.Candidate.UID = "candidate"
	s.Destination.UID = s.Candidate.UID
	for _, phase := range []string{"Evicting", "Detached", "AllowingAttach", "Restoring", "Commit", "Publishing", "Committed"} {
		now = now.Add(100 * time.Millisecond)
		next := addGuestReadings(t, s, phase, now)
		if !s.checkMounts(next) {
			t.Fatal("refused", phase)
		}
		before, _ := json.Marshal(map[string]any{"controllerChecks": s.ControllerChecks})
		after, _ := json.Marshal(map[string]any{"controllerChecks": next.ControllerChecks})
		if err := pin(before, after); err != nil {
			t.Fatal(err)
		}
		bad := next
		bad.ControllerChecks = maps.Clone(next.ControllerChecks)
		delete(bad.ControllerChecks, phase)
		if s.checkMounts(bad) {
			t.Fatal("missing", phase)
		}
		node, _, _ := next.expectedMount()
		for _, nodes := range [][]string{nil, {s.Source.Node}, {s.Target}} {
			if node == "" && len(nodes) == 0 || len(nodes) == 1 && nodes[0] == node {
				continue
			}
			bad.ControllerChecks[phase] = guestReading(t, now, nodes, nil)
			if s.checkMounts(bad) {
				t.Fatal("wrong publication", phase, nodes)
			}
		}
		bad.ControllerChecks[phase] = s.ControllerChecks["Preparing"]
		if s.checkMounts(bad) {
			t.Fatal("replayed", phase)
		}
		s = next
	}
}

func TestQueueMustKeepSelectedPublication(t *testing.T) {
	m := mountScope{AuditController: true}
	c := guestController()
	a := &plan.CSIAudit{Controller: &c, Publication: &plan.CSIComparison{Matches: true, Nodes: 1, Capacity: "matches-pv", CapacityBytes: guestCapacity}}
	if !m.matchesController(a) || m.matchesController(nil) {
		t.Fatal("missing selected comparison")
	}
	a.Publication.Nodes = 0
	if m.matchesController(a) {
		t.Fatal("no active writer")
	}
	a.Publication = nil
	if m.matchesController(a) {
		t.Fatal("lost lookup")
	}
}
