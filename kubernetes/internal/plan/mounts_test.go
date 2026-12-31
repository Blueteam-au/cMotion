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

const (
	firstNode  = "11111111-1111-1111-1111-111111111111"
	secondNode = "22222222-2222-2222-2222-222222222222"
	firstBoot  = "33333333-3333-3333-3333-333333333333"
	secondBoot = "44444444-4444-4444-4444-444444444444"
)

func mountReceipt(t *testing.T, name string, when time.Time, entries ...mountstate.Entry) mountstate.Receipt {
	t.Helper()
	uid, boot := firstNode, firstBoot
	if name == "b" {
		uid, boot = secondNode, secondBoot
	}
	if entries == nil {
		entries = []mountstate.Entry{}
	}
	r, err := mountstate.New(name, uid, boot, "mnt:[5555]", entries, when)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func mountCluster() (cluster, Options) {
	c, o := nodeFixture()
	o.AuditVolumes = false
	identifyMountWorkers(c)
	return c, o
}

func identifyMountWorkers(c cluster) {
	for name, ids := range map[string][2]string{"a": {firstNode, firstBoot}, "b": {secondNode, secondBoot}} {
		c["nodes "+name] = strings.NewReplacer("uid-"+name, ids[0], `"nodeInfo":{`, `"allocatable":{"cpu":"4","memory":"2Gi","pods":"100"},"nodeInfo":{"bootID":"`+ids[1]+`",`).Replace(c["nodes "+name])
	}
}

func TestMountEvidenceJoinsSourceAndDestination(t *testing.T) {
	c, o := mountCluster()
	o.Resource, o.AllNamespaces, o.Namespace = "pod/db-0", false, "app"
	now := time.Now()
	pub := mountstate.Publication(mountstate.CSI, "pod", "disk", true)
	stage := mountstate.Stage("disk.csi", "dont-print", true)
	ro := pub
	ro.Writable = false
	for _, tc := range []struct {
		name         string
		source, dest []mountstate.Entry
		ok           bool
	}{
		{"published", []mountstate.Entry{pub}, nil, true},
		{"staged", []mountstate.Entry{pub, stage}, nil, true},
		{"missing", nil, nil, false},
		{"read only", []mountstate.Entry{ro}, nil, false},
		{"other driver", []mountstate.Entry{mountstate.Publication(mountstate.Local, "pod", "disk", true)}, nil, false},
		{"other pod", []mountstate.Entry{mountstate.Publication(mountstate.CSI, "other", "disk", true)}, nil, false},
		{"overmount", []mountstate.Entry{pub, pub}, nil, false},
		{"other worker", []mountstate.Entry{pub}, []mountstate.Entry{pub}, false},
		{"residual stage", []mountstate.Entry{pub}, []mountstate.Entry{stage}, false},
		{"duplicate stage", []mountstate.Entry{pub, stage, stage}, nil, false},
		{"unclassified", []mountstate.Entry{pub}, []mountstate.Entry{{Kind: mountstate.Unknown}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o.Mounts = []mountstate.Receipt{mountReceipt(t, "a", now, tc.source...), mountReceipt(t, "b", now, tc.dest...)}
			r, err := Inspect(context.Background(), c, o)
			if err != nil || r.Executable || !r.MountsAudited || len(r.Pods) != 1 || len(r.Pods[0].Volumes) != 1 {
				t.Fatal(r, err)
			}
			v := r.Pods[0].Volumes[0]
			if v.Mounts == nil || v.Mounts.Matches != tc.ok || len(v.Blockers) < 1 || !v.AliasesAudited || (len(v.Blockers) == 1) != tc.ok {
				t.Fatal(v, v.Mounts)
			}
			raw, _ := json.Marshal(r)
			for _, secret := range []string{"dont-print", firstBoot, secondBoot, pub.Volume, stage.Volume, o.Mounts[0].Namespace} {
				if strings.Contains(string(raw), secret) {
					t.Fatal("disclosed mount or worker identity")
				}
			}
		})
	}
}

func TestClearanceRejectsOrphanMountAfterAllAPIObjectsDisappear(t *testing.T) {
	c, o := mountCluster()
	c["pods --all-namespaces"] = `{"items":[]}`
	c["volumeattachments.storage.k8s.io"] = `{"items":[]}`
	now := time.Now()
	for _, e := range []mountstate.Entry{{}, mountstate.Publication(mountstate.CSI, "pod", "disk", true),
		mountstate.Publication(mountstate.Local, "pod", "local", true), mountstate.Stage("driver", "opaque", false), {Kind: mountstate.Unknown}} {
		entries := []mountstate.Entry{}
		if e.Kind != "" {
			entries = append(entries, e)
		}
		o.Mounts = []mountstate.Receipt{mountReceipt(t, "a", now, entries...), mountReceipt(t, "b", now)}
		r, err := Inspect(context.Background(), c, o)
		if err != nil || r.Evacuation == nil || !r.Evacuation.Storage.NoReportedVolumes || r.Evacuation.Mounts == nil ||
			r.Evacuation.InventoryClear != (e.Kind == "") || r.Evacuation.Mounts.NoReportedMounts != (e.Kind == "") ||
			r.Evacuation.Mounts.Unmatched != len(entries) || len(r.Blockers) != len(entries) {
			t.Fatal(err, r)
		}
	}
}

func TestMountEvidenceRequiresExactWorkers(t *testing.T) {
	c, o := mountCluster()
	now := time.Now()
	a, b := mountReceipt(t, "a", now), mountReceipt(t, "b", now)
	for _, rows := range [][]mountstate.Receipt{{}, {a}, {b}, {a, a}, {a, b, a}, {a, mountReceipt(t, "b", now.Add(-5*time.Minute))},
		{mountReceipt(t, "a", now.Add(-80*time.Second)), b}, {mountReceipt(t, "wrong", now), b}} {
		o.Mounts = rows
		if _, err := Inspect(context.Background(), c, o); err == nil {
			t.Fatal("unexpected worker evidence")
		}
	}
	o.Mounts = []mountstate.Receipt{a, b}
	c["nodes b"] = strings.Replace(c["nodes b"], secondBoot, firstBoot, 1)
	if _, err := Inspect(context.Background(), c, o); err == nil {
		t.Fatal("worker rebooted")
	}
}

func TestEBSStageFromAlternateDriverBlocksClaim(t *testing.T) {
	c, o := mountCluster()
	o.Resource, o.AllNamespaces, o.Namespace = "pod/db-0", false, "app"
	for key, data := range c {
		c[key] = strings.NewReplacer("disk.csi", standardEBS, "dont-print", "vol-0123456789abcdef0").Replace(data)
	}
	now := time.Now()
	pub := mountstate.Publication(mountstate.CSI, "pod", "disk", true)
	stage := mountstate.Stage(autoEBS, "vol-0123456789abcdef0", true)
	for _, from := range []bool{false, true} {
		a, b := []mountstate.Entry{pub}, []mountstate.Entry{stage}
		if from {
			a, b = append(a, stage), nil
		}
		o.Mounts = []mountstate.Receipt{mountReceipt(t, "a", now, a...), mountReceipt(t, "b", now, b...)}
		r, err := Inspect(context.Background(), c, o)
		if err != nil {
			t.Fatal(err)
		}
		if report := r.Pods[0].Volumes[0].Mounts; report == nil || report.Matches || report.OtherStages != 1 {
			t.Fatal("missed stale alternate provisioner stage", report)
		}
	}
}

func TestSameWorkerIsNotProofOfExclusiveDestination(t *testing.T) {
	c, o := mountCluster()
	o.Resource, o.To, o.AllNamespaces, o.Namespace = "pod/db-0", "a", false, "app"
	pub := mountstate.Publication(mountstate.CSI, "pod", "disk", true)
	o.Mounts = []mountstate.Receipt{mountReceipt(t, "a", time.Now(), pub)}
	r, err := Inspect(context.Background(), c, o)
	if err == nil && r.Pods[0].Volumes[0].Mounts.Matches {
		t.Fatal("accepted a single source reading as another worker")
	}
}

func TestStagingMustMatchLiveNodeCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		source, target, observed, matches bool
	}{
		{"direct", false, false, false, true},
		{"staged", true, true, true, true},
		{"missing stage", true, true, false, false},
		{"unexpected stage", false, false, true, false},
		{"inconsistent target", true, false, true, false},
		{"inconsistent source", false, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, o := observedCSI(t)
			identifyMountWorkers(c)
			o.CSI[0].Node.Stage, o.CSI[1].Node.Stage = tc.source, tc.target
			for i, row := range o.CSI {
				receipt, err := csistatus.New(row.Sample, time.Now())
				if err != nil {
					t.Fatal(err)
				}
				o.CSI[i] = receipt
			}
			rows := []mountstate.Entry{mountstate.Publication(mountstate.CSI, "pod", "disk", true)}
			if tc.observed {
				rows = append(rows, mountstate.Stage("disk.csi", "dont-print", true))
			}
			now := time.Now()
			o.Mounts = []mountstate.Receipt{mountReceipt(t, "a", now, rows...), mountReceipt(t, "b", now)}
			r, err := Inspect(context.Background(), c, o)
			if err != nil || !r.CSIAudited || r.Executable || len(r.Pods) != 1 || len(r.Pods[0].Volumes) != 1 {
				t.Fatal(r, err)
			}
			p := r.Pods[0]
			v := p.Volumes[0]
			if v.Mounts == nil || v.Mounts.Matches != tc.matches || !slices.Contains(v.Blockers, ReleaseFence) ||
				slices.Contains(p.Blockers, "unverified volume publication: data") == tc.matches {
				t.Fatal(v.Mounts, v.Blockers, p.Blockers)
			}
		})
	}
}
