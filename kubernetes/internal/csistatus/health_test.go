package csistatus

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNodeReadings(t *testing.T) {
	sample := func() Sample {
		return Sample{Driver: "disk.csi", Version: Version("1"), Node: &Node{Name: "worker", ID: NodeID("worker"),
			Health: &Health{Worker: digest("worker", "abc"), Volumes: []Reading{{Pod: digest("pod", "abc"), PV: VolumeID("pv"),
				Volume: VolumeID("disk"), Bytes: true, Status: Unreported}}}}}
	}
	for _, condition := range []string{Normal, Abnormal, Unreported} {
		s := sample()
		s.Node.Health.Condition = condition != Unreported
		s.Node.Health.Volumes[0].Status = condition
		now := time.Now()
		r, err := New(s, now)
		if err != nil || !r.Fresh(now) {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(r)
		if got, err := Read(strings.NewReader(string(raw))); err != nil || len(got) != 1 || got[0].Node.Health.Volumes[0] != s.Node.Health.Volumes[0] {
			t.Fatal(err)
		}
		for _, bad := range []string{strings.Replace(string(raw), `"inodes":false,`, "", 1), strings.Replace(string(raw), `"inodes":false`, `"inodes":null`, 1),
			strings.Replace(string(raw), `"bytes":true`, `"bytes":false`, 1), strings.Replace(string(raw), `"worker":`, `"worker":"x","worker":`, 1)} {
			if _, err := Read(strings.NewReader(bad)); err == nil {
				t.Fatal("noncanonical observation")
			}
		}
	}
	for i, mutate := range []func(*Health){
		func(h *Health) { h.Worker = "abc" },
		func(h *Health) { h.Volumes = nil },
		func(h *Health) { h.Volumes[0].Pod = "raw" },
		func(h *Health) { h.Volumes[0].PV = "raw" },
		func(h *Health) { h.Volumes[0].Volume = VolumeID("") },
		func(h *Health) { h.Volumes[0].Status = "invalid" },
		func(h *Health) { h.Volumes[0].Status = Normal },
		func(h *Health) { h.Condition = true },
		func(h *Health) { h.Volumes[0].Bytes = false },
		func(h *Health) { x := h.Volumes[0]; x.PV = VolumeID("other"); h.Volumes = append(h.Volumes, x) },
		func(h *Health) { x := h.Volumes[0]; x.Volume = VolumeID("other"); h.Volumes = append(h.Volumes, x) },
	} {
		s := sample()
		mutate(s.Node.Health)
		if _, err := New(s, time.Now()); err != ErrReceipt {
			t.Fatal(i, err)
		}
	}
}
