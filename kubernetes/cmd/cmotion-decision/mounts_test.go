package main

import (
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

const bootA = "11111111-1234-1234-1234-111111111111"
const bootB = "22222222-1234-1234-1234-222222222222"

func mountSamples(t *testing.T, now time.Time, a, b []mountstate.Entry) []mountstate.Receipt {
	t.Helper()
	x, err := mountstate.New("a", creatorUID, bootA, "mnt:[101]", a, now)
	if err != nil {
		t.Fatal(err)
	}
	y, err := mountstate.New("b", webhookUID, bootB, "mnt:[101]", b, now)
	if err != nil {
		t.Fatal(err)
	}
	return []mountstate.Receipt{x, y}
}

func sourceEvidence(t *testing.T, now time.Time) state {
	initial := mountSamples(t, now, []mountstate.Entry{mountstate.Publication(mountstate.CSI, "before", "disk", true)}, []mountstate.Entry{})
	volume := volumeIdentity{"disk", "volume", "claim"}
	s := state{Storage: "csi", Phase: "Preparing", Source: task{UID: "before", Node: "a"}, Target: "b",
		Binding:     json.RawMessage(`{"claimUID":"claim","volumeUID":"volume"}`),
		MountChecks: map[string][]mountstate.Receipt{"Preparing": initial},
		MountScope: &mountScope{Workers: map[string]string{"a": initial[0].WorkerKey(), "b": initial[1].WorkerKey()},
			Volumes: map[string]volumeIdentity{"a": volume, "b": volume}}}
	return s
}

func TestMountChecksCannotBeReplayedAfterDetach(t *testing.T) {
	now := time.Now().Add(-10 * time.Second)
	s := sourceEvidence(t, now)
	if !s.beginMounts() {
		t.Fatal("valid source rejected")
	}
	for _, stage := range []string{"Evicting", "Detached", "AllowingAttach", "Restoring", "Commit", "Publishing", "Committed"} {
		previous := s.MountChecks
		n := s
		n.Candidate.UID = "after"
		n.Destination = task{UID: "after", Node: "b"}
		n.Phase = stage
		n.MountChecks = maps.Clone(previous)
		if s.checkMounts(n) {
			t.Fatal(stage, "omission")
		}
		now = now.Add(250 * time.Millisecond)
		a, b := []mountstate.Entry{}, []mountstate.Entry{}
		switch stage {
		case "Evicting":
			a = append(a, mountstate.Publication(mountstate.CSI, "before", "disk", true))
		case "Detached", "AllowingAttach":
			if stage == "AllowingAttach" {
				n.MountChecks[stage] = previous["Detached"]
				if s.checkMounts(n) {
					t.Fatal("replayed detached observation")
				}
			}
		default:
			b = append(b, mountstate.Publication(mountstate.CSI, "after", "disk", true))
		}
		n.MountChecks[stage] = mountSamples(t, now, a, append(b, mountstate.Publication(mountstate.CSI, "after", "disk", true)))
		if s.checkMounts(n) {
			t.Fatal(stage, "second writer")
		}
		n.MountChecks[stage] = mountSamples(t, now, a, b)
		if !s.checkMounts(n) {
			t.Fatal("rejected", stage)
		}
		delete(n.MountChecks, "Preparing")
		if s.checkMounts(n) {
			t.Fatal("lost source history")
		}
		n.MountChecks["Preparing"] = previous["Preparing"]
		s = n
	}
}

func TestMountsRequireMatchingWorkerAndBinding(t *testing.T) {
	for _, change := range []func(*state){
		func(s *state) { s.MountScope.Workers["b"] = "other" },
		func(s *state) { s.MountScope.Volumes["b"] = volumeIdentity{"disk", "wrong", "claim"} },
		func(s *state) { s.MountChecks["Preparing"][1] = s.MountChecks["Preparing"][0] },
		func(s *state) { s.MountChecks["Preparing"][0].Entries[0].Writable = false },
		func(s *state) { s.Binding = json.RawMessage(`{}`) },
		func(s *state) { s.MountChecks["Detached"] = s.MountChecks["Preparing"] },
		func(s *state) { s.MountScope = nil },
	} {
		s := sourceEvidence(t, time.Now())
		change(&s)
		if s.beginMounts() {
			t.Fatal("incorrect source accepted")
		}
	}
	stale := sourceEvidence(t, time.Now().Add(-5*time.Minute))
	if stale.beginMounts() {
		t.Fatal("expired observation")
	}
	s := sourceEvidence(t, time.Now())
	s.Storage = "local"
	s.Binding = json.RawMessage(`{"a":{"pv":"first","claim":"one"},"b":{"pv":"second","claim":"two"}}`)
	s.MountScope.Volumes = map[string]volumeIdentity{"a": {"cmotion-a", "first", "one"}, "b": {"cmotion-b", "second", "two"}}
	s.MountChecks["Preparing"] = mountSamples(t, time.Now(), []mountstate.Entry{mountstate.Publication(mountstate.Local, "before", "cmotion-a", true)}, []mountstate.Entry{})
	if !s.beginMounts() {
		t.Fatal("local publication")
	}
	s.MountScope.Volumes["b"] = s.MountScope.Volumes["a"]
	if s.beginMounts() {
		t.Fatal("same local claim twice")
	}
}

func TestQueueRequiresMountEvidenceUntilWorkerClear(t *testing.T) {
	pair := sourceEvidence(t, time.Now()).MountScope
	l := ledger{Owners: map[string]owner{"store": {MountScope: pair}}}
	e := evacuation{Queue: []member{{App: "store"}}}
	r := plan.Report{MountsAudited: true, MountWorkers: maps.Clone(pair.Workers), Evacuation: &plan.Evacuation{
		Mounts: &plan.NodeMounts{Publications: 1}}}
	if err := e.auditMounts(&l, r); err != nil {
		t.Fatal(err)
	}
	e.Completed = 1
	if e.auditMounts(&l, r) == nil {
		t.Fatal("residual publication")
	}
	r.Evacuation.Mounts = &plan.NodeMounts{NoReportedMounts: true}
	if err := e.auditMounts(&l, r); err != nil {
		t.Fatal(err)
	}
	r.Evacuation.Mounts.Stages = 1
	if e.auditMounts(&l, r) == nil {
		t.Fatal("residual staging mount")
	}
	r.Evacuation.Mounts.Stages = 0
	r.MountWorkers["a"] = "other"
	if e.auditMounts(&l, r) == nil {
		t.Fatal("different worker")
	}
	r.MountWorkers = nil
	r.Evacuation.Mounts = nil
	r.MountsAudited = false
	if e.auditMounts(&l, r) == nil {
		t.Fatal("lost audit after final movement")
	}
}

func TestPinAppendsOnlyNewMountCheck(t *testing.T) {
	before := json.RawMessage(`{"mountChecks":{"Preparing":[1]}}`)
	after := json.RawMessage(`{"mountChecks":{"Preparing":[1],"Evicting":[2]}}`)
	if err := pin(before, after); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`{}`, `{"mountChecks":{"Preparing":[2]}}`, `{"mountChecks":{"Evicting":[2]}}`} {
		if pin(before, json.RawMessage(bad)) == nil {
			t.Fatal("rewrote pinned history")
		}
	}
}

func TestStagedDiskRequiresBothMountsAndAnEmptyDetach(t *testing.T) {
	now := time.Now().Add(-time.Second)
	s := sourceEvidence(t, now)
	a := mountstate.Stage("disk.example", "test", true)
	pub := s.MountChecks["Preparing"][0].Entries[0]
	binding := csifence.Binding{ClaimUID: "claim", VolumeUID: "volume", StageKey: a.Volume}
	s.Binding, _ = json.Marshal(binding)
	s.CSISource = &csifence.Observation{Binding: binding}
	s.MountScope.StageKey = a.Volume
	if s.beginMounts() {
		t.Fatal("missing source stage")
	}
	s.MountChecks["Preparing"] = mountSamples(t, now, []mountstate.Entry{pub, a}, []mountstate.Entry{})
	if !s.beginMounts() {
		t.Fatal("staged source rejected")
	}
	n := s
	n.Phase = "Detached"
	n.MountChecks = maps.Clone(s.MountChecks)
	now = now.Add(time.Millisecond)
	n.MountChecks[n.Phase] = mountSamples(t, now, []mountstate.Entry{a}, []mountstate.Entry{})
	if s.checkMounts(n) {
		t.Fatal("stale stage accepted as released")
	}
	n.MountChecks[n.Phase] = mountSamples(t, now, []mountstate.Entry{}, []mountstate.Entry{})
	if !s.checkMounts(n) {
		t.Fatal("complete detach rejected")
	}
	s = n
	n.Phase = "Restoring"
	n.Candidate.UID = "after"
	n.MountChecks = maps.Clone(s.MountChecks)
	now = now.Add(time.Millisecond)
	pub = mountstate.Publication(mountstate.CSI, "after", "disk", true)
	for _, bad := range []mountstate.Entry{mountstate.Stage("another", "test", true), mountstate.Stage("disk.example", "test", false)} {
		n.MountChecks[n.Phase] = mountSamples(t, now, []mountstate.Entry{}, []mountstate.Entry{pub, bad})
		if s.checkMounts(n) {
			t.Fatal("foreign or read-only destination stage")
		}
	}
	n.MountChecks[n.Phase] = mountSamples(t, now, []mountstate.Entry{}, []mountstate.Entry{pub, a})
	if !s.checkMounts(n) {
		t.Fatal("correct destination rejected")
	}
}
