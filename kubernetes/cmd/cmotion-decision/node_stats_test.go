package main

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func statsSample(t *testing.T, s state, at time.Time, change func(*csistatus.Sample)) csistatus.Receipt {
	t.Helper()
	n, pod, _ := s.expectedMount()
	pin := s.MountScope.Stats
	health := &csistatus.Health{Worker: s.MountScope.Workers[n], Volumes: []csistatus.Reading{{
		Pod: mountstate.PodKey(pod), PV: mountstate.VolumeKey("disk"), Volume: pin.Volume, Status: csistatus.Unreported, Bytes: true, Inodes: true,
	}}}
	sample := csistatus.Sample{Driver: statsDriver, Version: pin.Version, Node: &csistatus.Node{Name: n, ID: csistatus.NodeID(n), SingleNodeMultiWriter: true, Health: health}}
	if change != nil {
		change(&sample)
	}
	r, err := csistatus.New(sample, at)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestPinVolumeStats(t *testing.T) {
	at := time.Now().Add(-10 * time.Second)
	s := sourceEvidence(t, at)
	s.Storage = "nfs"
	s.ShareSource = &csifence.Share{Binding: csifence.Binding{Driver: statsDriver}}
	s.MountScope.Stats = &statsIdentity{Version: csistatus.Version("v"), Volume: csistatus.VolumeID("v")}
	if s.beginMounts() {
		t.Fatal("missing first sample")
	}
	s.NodeStats = map[string]csistatus.Receipt{}
	for i, change := range []func(*csistatus.Sample){
		func(x *csistatus.Sample) { x.Driver = "other" },
		func(x *csistatus.Sample) { x.Version = csistatus.Version("other") },
		func(x *csistatus.Sample) { x.Node.ID = csistatus.NodeID("b") },
		func(x *csistatus.Sample) { x.Node.Name = "b" },
		func(x *csistatus.Sample) { x.Node.Stage = true },
		func(x *csistatus.Sample) { x.Node.Health = nil },
		func(x *csistatus.Sample) { x.Node.Health.Worker = strings.Repeat("f", 64) },
		func(x *csistatus.Sample) { x.Node.Health.Volumes[0].PV = mountstate.VolumeKey("other") },
		func(x *csistatus.Sample) { x.Node.Health.Volumes[0].Pod = mountstate.PodKey("other") },
		func(x *csistatus.Sample) { x.Node.Health.Volumes[0].Volume = csistatus.VolumeID("other") },
		func(x *csistatus.Sample) { x.Node.Health.Volumes[0].Bytes = false },
		func(x *csistatus.Sample) {
			x.Node.Health.Condition = true
			x.Node.Health.Volumes[0].Status = csistatus.Abnormal
		},
	} {
		s.NodeStats[s.Phase] = statsSample(t, s, at, change)
		if s.beginMounts() {
			t.Fatal("invalid source observation", i)
		}
	}
	s.NodeStats[s.Phase] = statsSample(t, s, at.Add(-time.Millisecond), nil)
	if s.beginMounts() {
		t.Fatal("sample before its mount check")
	}
	s.NodeStats[s.Phase] = statsSample(t, s, at, nil)
	if !s.beginMounts() {
		t.Fatal("expected source sample")
	}
	for _, stage := range []string{"Evicting", "StorageStopped", "StartingStorage", "Restoring", "Commit", "Publishing", "Committed"} {
		next := s
		next.Phase = stage
		next.DurationMs = 500
		next.Candidate.UID = "after"
		next.Destination = task{UID: "after", Node: "b"}
		next.MountChecks = maps.Clone(s.MountChecks)
		next.NodeStats = maps.Clone(s.NodeStats)
		at = at.Add(time.Second)
		a, b := []mountstate.Entry{}, []mountstate.Entry{}
		worker, pod, _ := next.expectedMount()
		if worker == "a" {
			a = append(a, mountstate.Publication(mountstate.CSI, pod, "disk", true))
		}
		if worker == "b" {
			b = append(b, mountstate.Publication(mountstate.CSI, pod, "disk", true))
		}
		next.MountChecks[stage] = mountSamples(t, at, a, b)
		if worker != "" {
			if s.checkMounts(next) {
				t.Fatal(stage, "missing sample")
			}
			next.NodeStats[stage] = s.NodeStats["Preparing"]
			if s.checkMounts(next) {
				t.Fatal(stage, "replayed sample")
			}
			next.NodeStats[stage] = statsSample(t, next, at, nil)
		} else {
			next.NodeStats[stage] = s.NodeStats["Preparing"]
			if s.checkMounts(next) {
				t.Fatal("sampled an unmounted volume")
			}
			delete(next.NodeStats, stage)
		}
		if stage == "StartingStorage" {
			if s.checkMounts(next) {
				t.Fatal("missing refusal for old owner")
			}
			next.AbsentStatsMs = 80
		}
		if !s.checkMounts(next) {
			t.Fatal("unexpected refusal", stage)
		}
		changed := next
		changed.NodeStats = maps.Clone(next.NodeStats)
		delete(changed.NodeStats, "Preparing")
		if s.checkMounts(changed) {
			t.Fatal("accepted lost source evidence", stage)
		}
		s = next
	}
	q := &plan.CSIAudit{Health: &plan.CSIVolumeHealth{Mount: true, Status: csistatus.Unreported, Bytes: true, Inodes: true}}
	if !s.MountScope.matchesStats(q) || s.MountScope.matchesStats(nil) {
		t.Fatal("unexpected inventory projection")
	}
	q.Health.Status = csistatus.Normal
	if s.MountScope.matchesStats(q) {
		t.Fatal("driver reported unexpected condition")
	}
}

func TestStatsEvidencePin(t *testing.T) {
	before := json.RawMessage(`{"phase":"Frozen","nodeStats":{"Preparing":{"checksum":"first"}}}`)
	after := json.RawMessage(`{"phase":"Evicting","nodeStats":{"Preparing":{"checksum":"first"},"Evicting":{"checksum":"second"}}}`)
	rollback := json.RawMessage(`{"phase":"RollingBack","nodeStats":{"Preparing":{"checksum":"first"},"RollingBack":{"checksum":"third"}}}`)
	if err := pin(before, after); err != nil {
		t.Fatal(err)
	}
	if err := pin(before, rollback); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []json.RawMessage{before, rollback, json.RawMessage(strings.Replace(string(after), "first", "changed", 1))} {
		if pin(after, bad) == nil {
			t.Fatal("sample dropped or overwritten")
		}
	}
}

func TestStatsAbortStillRequiresOriginalMount(t *testing.T) {
	at := time.Now().Add(-5 * time.Second)
	s := sourceEvidence(t, at)
	s.Storage = "nfs"
	s.ShareSource = &csifence.Share{Binding: csifence.Binding{Driver: statsDriver}}
	s.MountScope.Stats = &statsIdentity{Version: csistatus.Version("v"), Volume: csistatus.VolumeID("v")}
	s.NodeStats = map[string]csistatus.Receipt{s.Phase: statsSample(t, s, at, nil)}
	if !s.beginMounts() {
		t.Fatal("expected source sample")
	}
	s.Phase = "Frozen"
	for _, stage := range []string{"RollingBack", "RolledBack"} {
		next := s
		at = at.Add(time.Second)
		next.Phase = stage
		next.MountChecks = maps.Clone(s.MountChecks)
		next.NodeStats = maps.Clone(s.NodeStats)
		next.MountChecks[stage] = mountSamples(t, at, []mountstate.Entry{mountstate.Publication(mountstate.CSI, "before", "disk", true)}, []mountstate.Entry{})
		next.NodeStats[stage] = statsSample(t, next, at, func(x *csistatus.Sample) { x.Node.Health.Volumes[0].Pod = mountstate.PodKey("other") })
		if s.checkMounts(next) {
			t.Fatal("foreign writer during rollback", stage)
		}
		next.NodeStats[stage] = statsSample(t, next, at, nil)
		if !s.checkMounts(next) {
			t.Fatal("valid rollback refused", stage)
		}
		s = next
	}
}
