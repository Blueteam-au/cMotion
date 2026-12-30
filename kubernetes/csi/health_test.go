package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
)

const (
	workerUID = "ad31a707-993f-44f5-88e3-81df53d97c01"
	bootID    = "ad31a707-993f-44f5-88e3-81df53d97c02"
	ownerUID  = "ad31a707-993f-44f5-88e3-81df53d97c03"
	target    = `{"podUID":"` + ownerUID + `","pv":"data.example"}`
	info      = `{"attachmentID":"csi-a","driverName":"test.csi","nodeName":"worker-a","specVolID":"data.example","volumeHandle":"private-handle","volumeLifecycleMode":"Persistent"}`
)

func statsRequest(t *testing.T) request {
	t.Helper()
	args := strings.Fields("node --driver test.csi --node worker-a --volume-stats --node-uid " + workerUID)
	r, err := parse(args, strings.NewReader(target+"\n"))
	if err != nil || len(r.publications) != 1 || r.publications[0] != (publication{ownerUID, "data.example"}) || r.uid != workerUID || len(r.handles) != 0 {
		t.Fatal(r, err)
	}
	return r
}

func TestPublicationInput(t *testing.T) {
	statsRequest(t)
	inputs := []string{"", "null", target + target, target + strings.Replace(target, ownerUID, bootID, 1),
		strings.Replace(target, ownerUID, "x", 1), strings.Replace(target, "podUID", "podUid", 1),
		strings.Replace(target, "data.example", "../escape", 1), strings.Replace(target, "data.example", "bad..name", 1),
		strings.Replace(target, "{", `{"path":"/private",`, 1), strings.Replace(target, "{", `{"pv":"other",`, 1),
		strings.Repeat(" ", 128<<10) + target}
	var many strings.Builder
	for i := 0; i <= csistatus.MaxVolumes; i++ {
		fmt.Fprintln(&many, strings.Replace(target, "data.example", fmt.Sprintf("data-%d", i), 1))
	}
	for i, row := range append(inputs, many.String()) {
		if a, err := targets(strings.NewReader(row), workerUID); err != errStats || a != nil {
			t.Fatal(i, err)
		}
	}
	for _, args := range []string{"node --node worker-a --volume-stats", "node --node worker-a --node-uid " + workerUID,
		"node --node worker-a --volume-stats --node-uid invalid", "controller --volume-stats --node-uid " + workerUID} {
		if _, err := parse(strings.Fields(args+" --driver test.csi"), strings.NewReader(target)); err == nil {
			t.Fatal(args)
		}
	}
}

func TestExactPublication(t *testing.T) {
	r := statsRequest(t)
	p := r.publications[0]
	line := "36 23 0:33 / " + p.dir() + "/mount rw - nfs4 private:/share rw\n"
	read := func(q publication) ([]byte, error) {
		if q != p {
			t.Fatal("unexpected metadata lookup")
		}
		return []byte(info + "\n"), nil
	}
	before, err := r.localView(bootID, "mnt:[123]", strings.NewReader(line), read)
	m, _ := mountstate.New(r.node, r.uid, bootID, "mnt:[123]", []mountstate.Entry{}, time.Now())
	if err != nil || before.worker != m.WorkerKey() || len(before.handles) != 1 || before.handles[0] != "private-handle" {
		t.Fatal("bad local view", err)
	}
	for i, s := range []string{"", "bad\n", strings.Replace(line, "rw", "ro", 1), strings.Replace(line, "share rw", "share ro", 1),
		strings.Replace(line, "data.example", "other", 1), strings.Replace(line, ownerUID, bootID, 1), line + line,
		line + strings.Replace(line, ownerUID, bootID, 1), line + strings.Replace(line, "/mount ", "/mount/subpath ", 1)} {
		if _, err := r.localView(bootID, "mnt:[123]", strings.NewReader(s), func(publication) ([]byte, error) {
			t.Fatal("metadata read on invalid mount", i)
			return nil, nil
		}); err != errStats && err != errNoPublication {
			t.Fatal("unverified mount", i)
		}
	}
	for i, body := range []string{"", info + info, strings.Repeat("a", 65537), strings.Replace(info, "test.csi", "other", 1),
		strings.Replace(info, "worker-a", "other", 1), strings.Replace(info, "data.example", "other", 1),
		strings.Replace(info, "Persistent", "Ephemeral", 1), strings.Replace(info, "private-handle", "", 1),
		strings.Replace(info, "private-handle", `private\nhandle`, 1),
		strings.Replace(info, "{", `{"volumeHandle":"stale",`, 1),
		strings.Replace(info, `"specVolID"`, `"seLinuxMountContext":"private","specVolID"`, 1)} {
		if _, err := r.localView(bootID, "mnt:[123]", strings.NewReader(line), func(publication) ([]byte, error) { return []byte(body), nil }); err != errStats {
			t.Fatal("unverified metadata", i)
		}
	}
	r.publications = append(r.publications, publication{ownerUID, "second"})
	table := line + strings.Replace(line, "data.example", "second", 1)
	if _, err := r.localView(bootID, "mnt:[123]", strings.NewReader(table), func(q publication) ([]byte, error) {
		return []byte(strings.Replace(info, "data.example", q.PV, 1)), nil
	}); err != errStats {
		t.Fatal("accepted alias of the same CSI volume")
	}
}

func TestProjectStats(t *testing.T) {
	type usage = csi.VolumeUsage
	type reply = csi.NodeGetVolumeStatsResponse
	b, n := &usage{Unit: csi.VolumeUsage_BYTES, Total: 123}, &usage{Unit: csi.VolumeUsage_INODES, Total: 12}
	got, err := projectStats(&reply{Usage: []*usage{n, b}}, false)
	if err != nil || got != (csistatus.Reading{Status: csistatus.Unreported, Bytes: true, Inodes: true}) {
		t.Fatal(got, err)
	}
	for _, state := range []string{csistatus.Normal, csistatus.Abnormal} {
		got, err := projectStats(&reply{VolumeCondition: &csi.VolumeCondition{Abnormal: state == csistatus.Abnormal, Message: "private"}}, true)
		if err != nil || got != (csistatus.Reading{Status: state}) {
			t.Fatal(got, err)
		}
	}
	for i, resp := range []*reply{nil, {}, {VolumeCondition: &csi.VolumeCondition{}}, {Usage: []*usage{nil}},
		{Usage: []*usage{b, b}}, {Usage: []*usage{b, n, b}}, {Usage: []*usage{{Unit: csi.VolumeUsage_UNKNOWN}}},
		{Usage: []*usage{{Unit: csi.VolumeUsage_BYTES, Total: -1}}}, {Usage: []*usage{{Unit: csi.VolumeUsage_BYTES, Used: -1}}},
		{Usage: []*usage{{Unit: csi.VolumeUsage_BYTES, Available: -1}}}, {Usage: []*usage{{Unit: csi.VolumeUsage_BYTES, Available: 4, Total: 1}}},
		{Usage: []*usage{{Unit: csi.VolumeUsage_BYTES, Used: 10, Total: 1}}}} {
		if _, err := projectStats(resp, false); err != errStats {
			t.Fatal("invalid observations", i)
		}
	}
	if _, err := projectStats(&reply{Usage: []*usage{b}}, true); err != errStats {
		t.Fatal("missing volume condition")
	}
}

func (f *fakeDriver) NodeGetVolumeStats(_ context.Context, q *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	f.queries++
	if f.fault == "stats" || q.VolumeId != "private-handle" || q.StagingTargetPath != "" ||
		q.VolumePath != "/var/lib/kubelet/pods/"+ownerUID+"/volumes/kubernetes.io~csi/data.example/mount" {
		return nil, errors.New("private provider details")
	}
	return &csi.NodeGetVolumeStatsResponse{VolumeCondition: &csi.VolumeCondition{Message: "private condition"}, Usage: []*csi.VolumeUsage{
		{Unit: csi.VolumeUsage_BYTES, Total: 1000, Used: 123}}}, nil
}

func TestLocalStatisticsRPC(t *testing.T) {
	r := statsRequest(t)
	f := new(fakeDriver)
	if rec, err := r.observe(t.Context(), connection(t, f)); err == nil || !strings.Contains(err.Error(), "GET_VOLUME_STATS") || rec.Node != nil || f.queries != 0 {
		t.Fatal("statistics requested from an unsupported driver")
	}
	for _, fault := range []string{"", "view", "table", "worker", "handle", "stats", "after", "missing", "unmounted"} {
		f := &fakeDriver{fault: fault}
		calls := 0
		h, err := r.health(t.Context(), csi.NewNodeClient(connection(t, f)), true, func() (localMounts, error) {
			calls++
			v := localMounts{worker: strings.Repeat("a", 64), handles: []string{"private-handle"}}
			if fault == "view" || fault == "after" && calls > 1 {
				return localMounts{}, errors.New("private worker details")
			}
			if fault == "unmounted" {
				return localMounts{}, errNoPublication
			}
			if fault == "missing" {
				v.handles = nil
			}
			if calls > 1 {
				switch fault {
				case "worker":
					v.worker = strings.Repeat("b", 64)
				case "table":
					v.table[0]++
				case "handle":
					v.handles[0] = "different"
				}
			}
			return v, nil
		})
		if fault == "unmounted" {
			if err != errNoPublication || h != nil || f.queries != 0 {
				t.Fatal("dispatched a statistics call after unpublish")
			}
			continue
		}
		if fault != "" {
			if err != errStats || h != nil || (fault == "view" || fault == "missing") != (f.queries == 0) {
				t.Fatal("unverified node response", fault, err)
			}
			continue
		}
		if err != nil || f.queries != 1 || calls != 2 || h == nil || !h.Condition || len(h.Volumes) != 1 || h.Volumes[0] != (csistatus.Reading{
			Pod: mountstate.PodKey(ownerUID), PV: mountstate.VolumeKey("data.example"), Volume: csistatus.VolumeID("private-handle"), Status: csistatus.Normal, Bytes: true}) {
			t.Fatal("missing projected health", err)
		}
		data, _ := json.Marshal(h)
		for _, s := range []string{"private", ownerUID, "data.example", "kubelet"} {
			if strings.Contains(string(data), s) {
				t.Fatal("private stats leaked")
			}
		}
	}
}
