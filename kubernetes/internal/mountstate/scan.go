// Package mountstate projects Linux mount tables into private, read-only
// observations for comparing kubelet publications with API inventory.
package mountstate

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const (
	KubeletRoot = "/var/lib/kubelet"
	CSI         = "csi"
	StageCSI    = "stage"
	Local       = "local"
	NFS         = "nfs"
	Unknown     = "unclassified"
	maxEntries  = 16384
)

var (
	key       = regexp.MustCompile("^[0-9a-f]{64}$")
	nsRoot    = regexp.MustCompile(`^[a-z_]+:\[[0-9]+\]$`)
	errMounts = errors.New("invalid or incomplete Linux mount table")
)

// The projection has no device names, remote paths, volume handles, mount
// options or raw target paths. Keys are for comparison, not anonymization.
type Entry struct {
	Kind     string `json:"kind"`
	Pod      string `json:"pod"`
	Volume   string `json:"volume"`
	Writable bool   `json:"writable"`
}

func digest(value string) string {
	hash := sha256.Sum256([]byte(value))
	return hex.EncodeToString(hash[:])
}

func PodKey(uid string) string     { return digest("pod\x00" + uid) }
func VolumeKey(name string) string { return digest("volume\x00" + name) }

func Publication(kind, uid, name string, rw bool) Entry {
	return Entry{Kind: kind, Pod: PodKey(uid), Volume: VolumeKey(name), Writable: rw}
}

// Kubelet hashes the CSI volume handle when deriving the staging path.
func Stage(driver, handle string, rw bool) Entry { return staging(driver, digest(handle), rw) }

func staging(driver, hash string, rw bool) Entry {
	return Entry{Kind: StageCSI, Volume: digest("stage\x00" + driver + "\x00" + hash), Writable: rw}
}

func (e Entry) valid() bool {
	switch e.Kind {
	case CSI, Local, NFS:
		return key.MatchString(e.Volume) && key.MatchString(e.Pod)
	case StageCSI:
		return key.MatchString(e.Volume) && e.Pod == ""
	case Unknown:
		return e.Volume == "" && e.Pod == ""
	}
	return false
}

func compare(a, b Entry) int {
	if c := cmp.Or(strings.Compare(a.Kind, b.Kind), strings.Compare(a.Pod, b.Pod), strings.Compare(a.Volume, b.Volume)); c != 0 {
		return c
	}
	if a.Writable == b.Writable {
		return 0
	}
	if a.Writable {
		return 1
	}
	return -1
}

// Preserve ambiguous mounts as blockers. Never infer an empty node from a
// volume-device, subpath, nested, alternate-root or unknown plugin mount.
func classify(path string, rw bool) Entry {
	unknown := Entry{Kind: Unknown, Writable: rw}
	target, ok := strings.CutPrefix(path, KubeletRoot+"/")
	if !ok {
		if strings.Contains(path, "/plugins/kubernetes.io/") || strings.Contains(path, "/pods/") &&
			(strings.Contains(path, "/volumes/") || strings.Contains(path, "/volumeDevices/") || strings.Contains(path, "/volume-subpaths/")) {
			return unknown
		}
		return Entry{}
	}
	if suffix, plugin := strings.CutPrefix(target, "plugins/kubernetes.io/"); plugin {
		parts := strings.Split(suffix, "/")
		if len(parts) == 4 && parts[0] == "csi" && validName(parts[1]) && key.MatchString(parts[2]) && parts[3] == "globalmount" {
			return staging(parts[1], parts[2], rw)
		}
		return unknown
	}
	if !strings.HasPrefix(target, "pods/") {
		return Entry{}
	}
	parts := strings.Split(target, "/")
	if len(parts) < 3 {
		return Entry{}
	}
	switch parts[2] {
	case "volume-subpaths", "volumeDevices":
		return unknown
	case "volumes":
		if len(parts) < 5 {
			return unknown
		}
	default:
		return Entry{}
	}
	switch parts[3] {
	case "kubernetes.io~secret", "kubernetes.io~projected", "kubernetes.io~configmap", "kubernetes.io~empty-dir", "kubernetes.io~downward-api":
		if len(parts) == 5 {
			return Entry{}
		}
		return unknown
	}
	if !uuid.MatchString(parts[1]) || !validName(parts[4]) {
		return unknown
	}
	switch {
	case len(parts) == 6 && parts[3] == "kubernetes.io~csi" && parts[5] == "mount":
		return Publication(CSI, parts[1], parts[4], rw)
	case len(parts) == 5 && parts[3] == "kubernetes.io~local-volume":
		return Publication(Local, parts[1], parts[4], rw)
	case len(parts) == 5 && parts[3] == "kubernetes.io~nfs":
		return Publication(NFS, parts[1], parts[4], rw)
	}
	return unknown
}

func access(opts string) (bool, bool) {
	fields := strings.Split(opts, ",")
	rw := slices.Contains(fields, "rw")
	return rw, rw != slices.Contains(fields, "ro")
}

func number(value string) bool {
	_, err := strconv.ParseUint(value, 10, 32)
	return err == nil
}

func device(value string) bool {
	major, minor, ok := strings.Cut(value, ":")
	return ok && number(major) && number(minor)
}

// Scan parses mountinfo, including variable optional fields before "-".
// Both per-mount and superblock flags must allow writes. Do not deduplicate
// overmounts. Require a complete final line even if no relevant path occurs.
func Scan(src io.Reader) ([]Entry, error) {
	in := &io.LimitedReader{R: src, N: (64 << 20) + 1}
	b := bufio.NewReaderSize(in, 1<<20)
	result := []Entry{}
	for line := 0; ; line++ {
		raw, err := b.ReadSlice('\n')
		if err == io.EOF && len(raw) == 0 && line > 0 && in.N > 0 {
			slices.SortFunc(result, compare)
			return result, nil
		}
		if err != nil || in.N == 0 {
			return nil, errMounts
		}
		left, right, ok := strings.Cut(string(raw), " - ")
		fields, fs := strings.Fields(left), strings.Fields(right)
		// Namespace mounts such as CNI network namespaces use net:[ino]
		// for the root field. The target is still an absolute path.
		if !ok || len(fields) < 6 || len(fs) < 3 || !number(fields[0]) || !number(fields[1]) ||
			!device(fields[2]) || !path.IsAbs(fields[3]) && !(fs[0] == "nsfs" && nsRoot.MatchString(fields[3])) ||
			!path.IsAbs(fields[4]) || path.Clean(fields[4]) != fields[4] {
			return nil, errMounts
		}
		mount, validMount := access(fields[5])
		super, validSuper := access(fs[2])
		if !validMount || !validSuper {
			return nil, errMounts
		}
		if item := classify(fields[4], mount && super); item.Kind != "" {
			if len(result) == maxEntries {
				return nil, errMounts
			}
			result = append(result, item)
		}
	}
}
