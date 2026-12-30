package plan

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
)

func observedCSI(t *testing.T) (cluster, Options) {
	t.Helper()
	c := withCSI()
	c["persistentvolumes"] = `{"items":[` + c["persistentvolumes disk"] + `]}`
	delete(c, "persistentvolumes disk")
	const nodes = "csinodes.storage.k8s.io"
	c[nodes] = strings.ReplaceAll(c[nodes], `"nodeID":`, `"topologyKeys":["zone"],"allocatable":{"count":4},"nodeID":`)
	o := Options{Resource: "pod/db-0", Namespace: "app", To: "b"}
	for _, name := range []string{"a", "b", ""} {
		s := csistatus.Sample{Driver: "disk.csi", Version: csistatus.Version("private version")}
		if name != "" {
			s.Node = &csistatus.Node{Name: name, ID: csistatus.NodeID(name), Limit: 4, Topology: csistatus.Topology(map[string]string{"zone": "east"}), Stage: true}
		} else {
			s.Controller = &csistatus.Controller{Publish: true, GetVolume: true, PublishedNodes: true, Snapshots: true, Clone: true, Publications: []csistatus.Publication{{CapacityBytes: 1 << 30, Volume: csistatus.VolumeID("dont-print"), Nodes: []string{csistatus.NodeID("a")}}}}
		}
		entry, err := csistatus.New(s, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		o.CSI = append(o.CSI, entry)
	}
	return c, o
}

func inspectCSI(t *testing.T, c cluster, o Options) VolumePlan {
	t.Helper()
	r, err := Inspect(context.Background(), c, o)
	if err != nil || !r.CSIAudited || r.Executable || len(r.Blockers) == 0 || len(r.Pods) != 1 || len(r.Pods[0].Volumes) != 1 {
		t.Fatal(r, err)
	}
	v := r.Pods[0].Volumes[0]
	if !v.AliasesAudited || v.CSI == nil || len(v.Blockers) == 0 {
		t.Fatal(v)
	}
	raw, _ := json.Marshal(r)
	for _, private := range []string{"dont-print", "private version", o.CSI[0].Version, csistatus.VolumeID("dont-print"), csistatus.NodeID("a"), o.CSI[0].Node.Topology, `"publications":`} {
		if private != "" && strings.Contains(string(raw), private) {
			t.Fatal("private driver data returned")
		}
	}
	return v
}

func TestCSILiveCoverage(t *testing.T) {
	c, o := observedCSI(t)
	v := inspectCSI(t, c, o)
	q := v.CSI
	if len(v.Blockers) != 1 || v.Blockers[0] != ReleaseFence || !q.SameVersion || !q.SameCapabilities || !q.Source.Stage ||
		!q.Source.Identity || !q.Destination.Limit || !q.Destination.Topology || !q.Controller.Clone ||
		q.Controller.Publications != nil || q.Publication == nil || q.Publication.Nodes != 1 || !q.Publication.Matches || q.Publication.Capacity != "matches-pv" {
		t.Fatal(v.Blockers, q)
	}
	o.CSI = o.CSI[:2]
	v = inspectCSI(t, c, o)
	if v.CSI.Controller != nil || v.CSI.Publication != nil || len(v.Blockers) != 1 {
		t.Fatal(v)
	}
}

func TestCSIChangesBlock(t *testing.T) {
	for _, fault := range []string{"identity", "shared", "limit", "topology", "stage", "version", "controller-version", "capability", "missing-size", "different-size", "empty", "different", "abnormal", "deleting", "label", "duplicate-key", "missing-limit", "unhealthy"} {
		t.Run(fault, func(t *testing.T) {
			c, o := observedCSI(t)
			dst := o.CSI[1].Node
			ctrl := o.CSI[2].Controller
			const nodes = "csinodes.storage.k8s.io"
			switch fault {
			case "identity":
				dst.ID = csistatus.NodeID("foreign")
			case "shared":
				dst.ID = o.CSI[0].Node.ID
			case "limit":
				dst.Limit = 1
			case "topology":
				dst.Topology = ""
			case "stage":
				dst.Stage = false
			case "version":
				o.CSI[0].Version = csistatus.Version("v2")
			case "controller-version":
				o.CSI[2].Version = csistatus.Version("v2")
			case "capability":
				ctrl.Publish = false
			case "empty":
				ctrl.Publications[0].Nodes = []string{}
			case "different":
				ctrl.Publications[0].Nodes = []string{dst.ID}
			case "missing-size":
				ctrl.Publications[0].CapacityBytes = 0
			case "different-size":
				ctrl.Publications[0].CapacityBytes = 2 << 30
			case "abnormal":
				ctrl.Publications[0].Abnormal = true
			case "deleting":
				c[nodes] = strings.Replace(c[nodes], `"uid":"reg-b"`, `"uid":"reg-b","deletionTimestamp":"x"`, 1)
			case "label":
				c["nodes b"] = strings.Replace(c["nodes b"], "east", "west", 1)
			case "duplicate-key":
				c[nodes] = strings.Replace(c[nodes], `["zone"]`, `["zone","zone"]`, 1)
			case "missing-limit":
				c[nodes] = strings.Replace(c[nodes], `"count":4`, `"unused":4`, 1)
			case "unhealthy":
				k := "volumeattachments.storage.k8s.io"
				c[k] = strings.Replace(c[k], `"attached":true`, `"attached":false`, 1)
			}
			for j, row := range o.CSI {
				r, err := csistatus.New(row.Sample, time.Now())
				if err != nil {
					t.Fatal(err)
				}
				o.CSI[j] = r
			}
			if v := inspectCSI(t, c, o); len(v.Blockers) < 2 {
				t.Fatal("missing blocker", v)
			}
		})
	}
}

func TestCSIRejectPartialAndForeign(t *testing.T) {
	for _, fault := range []string{"empty", "extra", "partial", "duplicate", "replay", "foreign", "foreign-driver", "handle", "extra-handle", "no-volume"} {
		c, o := observedCSI(t)
		now := time.Now()
		switch fault {
		case "empty":
			o.CSI = []csistatus.Receipt{}
		case "extra":
			n := *o.CSI[0].Node
			n.Name = "extra"
			o.CSI = append(o.CSI, csistatus.Receipt{Sample: csistatus.Sample{Node: &n, Driver: "disk.csi", Version: o.CSI[0].Version}})
		case "partial":
			o.CSI = o.CSI[:1]
		case "duplicate":
			o.CSI = append(o.CSI, o.CSI[2])
		case "replay":
			now = now.Add(-3 * time.Minute)
		case "foreign":
			o.CSI[1].Node.Name = "other"
		case "foreign-driver":
			o.CSI[2].Driver = "other"
		case "handle":
			o.CSI[2].Controller.Publications[0].Volume = csistatus.VolumeID("other")
		case "extra-handle":
			ctrl := o.CSI[2].Controller
			ctrl.Publications = append(ctrl.Publications, csistatus.Publication{Volume: csistatus.VolumeID("other"), Nodes: []string{}})
		case "no-volume":
			c = base()
		}
		for j, row := range o.CSI {
			r, err := csistatus.New(row.Sample, now)
			if err != nil {
				t.Fatal(err)
			}
			o.CSI[j] = r
		}
		if _, err := Inspect(context.Background(), c, o); err != errCSIScope {
			t.Fatal(fault, err)
		}
	}
}

func TestUnknownCSICapacityIsNotAMatch(t *testing.T) {
	s := &ClaimState{VolumeBytes: 1 << 30}
	for _, tc := range []struct {
		value            int64
		label            string
		attached, shared bool
	}{
		{0, "unknown", false, true}, {1 << 30, "matches-pv", true, true},
		{1 << 29, "mismatch", false, false}, {-1, "mismatch", false, false},
	} {
		q := CSIComparison{CapacityBytes: tc.value, Capacity: capacityComparison(tc.value, s)}
		if q.Capacity != tc.label || q.CapacityConsistent(s, true) != tc.attached || q.CapacityConsistent(s, false) != tc.shared {
			t.Fatal(tc, q)
		}
	}
}
