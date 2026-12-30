package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/container-storage-interface/spec/lib/go/csi"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/observation"
)

var (
	uuid             = regexp.MustCompile("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
	errNoPublication = errors.New("no writable CSI publication for the requested Pod and PV")
	errStats         = errors.New("cannot verify CSI statistics for the exact local kubelet publication")
)

type publication struct {
	Pod string `json:"podUID"`
	PV  string `json:"pv"`
}

func targets(src io.Reader, uid string) ([]publication, error) {
	if !uuid.MatchString(uid) {
		return nil, errStats
	}
	rows, err := observation.Read(src, 128<<10, errStats, func(p publication) (string, bool) {
		return p.PV, uuid.MatchString(p.Pod) && csistatus.Name(p.PV)
	})
	if err != nil || len(rows) > csistatus.MaxVolumes {
		return nil, errStats
	}
	return rows, nil
}

// The operator supplies a Pod UID and PV name only. Resolve the handle
// from the node-owned sibling of the *mounted* target, never from a caller
// path, mount contents, a driver-wide listing or an environment variable.
func (p publication) dir() string {
	return mountstate.KubeletRoot + "/pods/" + p.Pod + "/volumes/kubernetes.io~csi/" + p.PV
}

func (p publication) handle(driver, node string, raw []byte) (string, error) {
	var fields map[string]string
	if len(raw) > 64<<10 || !utf8.Valid(raw) || json.Unmarshal(raw, &fields) != nil ||
		fields["specVolID"] != p.PV || fields["nodeName"] != node || fields["driverName"] != driver ||
		fields["volumeLifecycleMode"] != "Persistent" || fields["seLinuxMountContext"] != "" {
		return "", errStats
	}
	// kubelet writes a compact string map with json.Encoder. Reject
	// ambiguous keys or values such as null on a condition field.
	canonical, err := json.Marshal(fields)
	if err != nil || !bytes.Equal(bytes.TrimSpace(raw), canonical) {
		return "", errStats
	}
	id := fields["volumeHandle"]
	if len(id) == 0 || len(id) > 1024 || strings.ContainsAny(id, "\x00\r\n") {
		return "", errStats
	}
	return id, nil
}

func metadataFile(p publication) ([]byte, error) {
	path := p.dir() + "/vol_data.json"
	real, err := filepath.EvalSymlinks(path)
	if err != nil || real != path {
		return nil, errStats
	}
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() || before.Size() <= 0 || before.Size() > 64<<10 {
		return nil, errStats
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, errStats
	}
	defer file.Close()
	if st, err := file.Stat(); err != nil || !os.SameFile(before, st) {
		return nil, errStats
	}
	data, err := io.ReadAll(io.LimitReader(file, (64<<10)+1))
	if err != nil || int64(len(data)) != before.Size() {
		return nil, errStats
	}
	return data, nil
}

type localMounts struct {
	worker  string
	table   [sha256.Size]byte
	handles []string
}

// Require the observer to see the caller's standard kubelet mount tree.
// Do not enter a driver or workload namespace to find a missing path.
func (r request) mounts() (localMounts, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return localMounts{}, errStats
	}
	ns, err := os.Readlink("/proc/self/ns/mnt")
	if err != nil {
		return localMounts{}, errStats
	}
	table, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return localMounts{}, errStats
	}
	defer table.Close()
	return r.localView(strings.TrimSpace(string(boot)), ns, table, metadataFile)
}

func (r request) localView(boot, ns string, table io.Reader, read func(publication) ([]byte, error)) (localMounts, error) {
	hash := sha256.New()
	entries, err := mountstate.Scan(io.TeeReader(table, hash))
	if err != nil {
		return localMounts{}, errStats
	}
	m, err := mountstate.New(r.node, r.uid, boot, ns, entries, time.Now())
	if err != nil {
		return localMounts{}, errStats
	}
	v := localMounts{worker: m.WorkerKey(), table: [sha256.Size]byte(hash.Sum(nil))}
	seen := map[string]bool{}
	for _, p := range r.publications {
		expected := mountstate.Publication(mountstate.CSI, p.Pod, p.PV, true)
		found := false
		for _, e := range entries {
			if e.Kind == mountstate.Unknown {
				return localMounts{}, errStats
			}
			if e.Volume == expected.Volume {
				if e != expected || found {
					return localMounts{}, errStats
				}
				found = true
			}
		}
		if !found {
			return localMounts{}, errNoPublication
		}
		raw, err := read(p)
		if err != nil {
			return localMounts{}, errStats
		}
		id, err := p.handle(r.driver, r.node, raw)
		if err != nil || seen[id] {
			return localMounts{}, errStats
		}
		seen[id] = true
		v.handles = append(v.handles, id)
	}
	return v, nil
}

// A condition is required when advertised. Usage is optional, and its
// byte totals need not match the requested capacity of a PVC.
func projectStats(resp *csi.NodeGetVolumeStatsResponse, condition bool) (csistatus.Reading, error) {
	var empty csistatus.Reading
	if resp == nil || condition != (resp.VolumeCondition != nil) || len(resp.Usage) > 2 || !condition && len(resp.Usage) == 0 {
		return empty, errStats
	}
	value := csistatus.Reading{Status: csistatus.Unreported}
	if condition {
		value.Status = csistatus.Normal
		if resp.VolumeCondition.Abnormal {
			value.Status = csistatus.Abnormal
		}
	}
	for _, u := range resp.Usage {
		if u == nil || u.Total < 0 || u.Available < 0 || u.Used < 0 || u.Available > u.Total || u.Used > u.Total {
			return empty, errStats
		}
		switch {
		case u.Unit == csi.VolumeUsage_BYTES && !value.Bytes:
			value.Bytes = true
		case u.Unit == csi.VolumeUsage_INODES && !value.Inodes:
			value.Inodes = true
		default:
			return empty, errStats
		}
	}
	return value, nil
}

func (r request) health(ctx context.Context, client csi.NodeClient, condition bool, view func() (localMounts, error)) (*csistatus.Health, error) {
	before, err := view()
	if err == errNoPublication {
		return nil, err
	}
	if err != nil || len(r.publications) == 0 || len(before.handles) != len(r.publications) {
		return nil, errStats
	}
	h := &csistatus.Health{Worker: before.worker, Condition: condition}
	for i, p := range r.publications {
		handle := before.handles[i]
		resp, err := client.NodeGetVolumeStats(ctx, &csi.NodeGetVolumeStatsRequest{VolumeId: handle, VolumePath: p.dir() + "/mount"})
		if err != nil {
			return nil, errStats
		}
		reading, err := projectStats(resp, condition)
		if err != nil {
			return nil, errStats
		}
		reading.Pod, reading.PV, reading.Volume = mountstate.PodKey(p.Pod), mountstate.VolumeKey(p.PV), csistatus.VolumeID(handle)
		h.Volumes = append(h.Volumes, reading)
	}
	after, err := view()
	if err != nil || !reflect.DeepEqual(before, after) || ctx.Err() != nil {
		return nil, errStats
	}
	return h, nil
}
