package plan

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
)

func nodeStatsFixture(t *testing.T) (cluster, Options) {
	t.Helper()
	c, o := observedCSI(t)
	nodes, _ := mountCluster()
	c["nodes a"], c["nodes b"] = nodes["nodes a"], nodes["nodes b"]
	at := time.Now()
	entry := mountstate.Publication(mountstate.CSI, "pod", "disk", true)
	o.Mounts = []mountstate.Receipt{mountReceipt(t, "a", at, entry, mountstate.Stage("disk.csi", "dont-print", true)), mountReceipt(t, "b", at)}
	health := &csistatus.Health{Worker: o.Mounts[0].WorkerKey(), Condition: true,
		Volumes: []csistatus.Reading{{Pod: entry.Pod, PV: entry.Volume, Volume: csistatus.VolumeID("dont-print"),
			Status: csistatus.Normal, Bytes: true, Inodes: true}}}
	o.CSI[0].Node.Health = health
	return c, o
}

func TestNodeHealth(t *testing.T) {
	for _, state := range []string{csistatus.Normal, csistatus.Abnormal, csistatus.Unreported, "empty-mount"} {
		c, o := nodeStatsFixture(t)
		h := o.CSI[0].Node.Health
		if state == "empty-mount" {
			o.Mounts[0] = mountReceipt(t, "a", time.Now())
		} else {
			h.Condition = state != csistatus.Unreported
			h.Volumes[0].Status = state
		}
		var err error
		o.CSI[0], err = csistatus.New(o.CSI[0].Sample, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		rep, err := Inspect(context.Background(), c, o)
		if err != nil || !rep.CSIAudited || !rep.MountsAudited || rep.Executable {
			t.Fatal(state, err)
		}
		v := rep.Pods[0].Volumes[0]
		a := v.CSI.Health
		if a == nil || !a.Bytes || !a.Inodes || a.Status != h.Volumes[0].Status || a.Mount != (state != "empty-mount") ||
			!slices.Contains(v.Blockers, ReleaseFence) ||
			slices.Contains(v.Blockers, "CSI node reports an abnormal volume condition") != (state == csistatus.Abnormal) ||
			slices.Contains(v.Blockers, "CSI node statistics lack an unambiguous writable source publication") != (state == "empty-mount") {
			t.Fatal(state, a, v.Blockers)
		}
		raw, err := json.Marshal(rep)
		// The existing mount audit includes a single per-node correlation key.
		if err != nil || rep.MountWorkers["a"] != h.Worker || strings.Count(string(raw), h.Worker) != 1 {
			t.Fatal("expected only the existing worker binding", err)
		}
		for i, private := range []string{h.Volumes[0].Pod, h.Volumes[0].PV, h.Volumes[0].Volume, "dont-print"} {
			if strings.Contains(string(raw), private) {
				t.Fatalf("private health evidence %d escaped into plan", i)
			}
		}
	}
}

func TestNodeHealthScope(t *testing.T) {
	for _, fault := range []string{"no-mount-audit", "other-worker", "different-handle", "unknown-pv", "foreign-pod", "extra", "destination", "skew"} {
		c, o := nodeStatsFixture(t)
		h := o.CSI[0].Node.Health
		when := time.Now()
		switch fault {
		case "no-mount-audit":
			o.Mounts = nil
		case "other-worker":
			h.Worker = o.Mounts[1].WorkerKey()
		case "different-handle":
			h.Volumes[0].Volume = csistatus.VolumeID("unknown")
		case "unknown-pv":
			h.Volumes[0].PV = mountstate.VolumeKey("other")
		case "foreign-pod":
			h.Volumes[0].Pod = mountstate.PodKey("other")
		case "extra":
			x := h.Volumes[0]
			x.Volume, x.PV = csistatus.VolumeID("unselected"), mountstate.VolumeKey("other")
			h.Volumes = append(h.Volumes, x)
		case "destination":
			h.Worker = o.Mounts[1].WorkerKey()
			o.CSI[1].Node.Health = h
			o.CSI[0].Node.Health = nil
		case "skew":
			when = when.Add(-time.Minute)
		}
		for i := 0; i < 2; i++ {
			var err error
			o.CSI[i], err = csistatus.New(o.CSI[i].Sample, when)
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := Inspect(t.Context(), c, o); err == nil {
			t.Fatal("accepted unrelated observations", fault)
		}
	}
}
