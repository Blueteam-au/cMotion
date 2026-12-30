// Package ocistatus shares the read-only containerd inspection rules and
// the restore handler's supported source image and cgroup layouts.
package ocistatus

import (
	"regexp"
	"strings"
)

var (
	idPattern     = regexp.MustCompile("^[0-9a-f]{64}$")
	uidPattern    = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
	imagePattern  = regexp.MustCompile("^[a-z0-9./_:-]+@sha256:[0-9a-f]{64}$")
	tagPattern    = regexp.MustCompile("^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$")
	namespacePath = regexp.MustCompile("^/proc/([1-9][0-9]*)/ns/(ipc|net|uts)$")
)

func Pinned(image string) bool { return imagePattern.MatchString(image) }

// ImageSource never performs tag resolution. The current image reference
// must be the digest reported by CRI for the already-running container.
func ImageSource(requested, resolved string) string {
	if !Pinned(resolved) {
		return "unverified"
	}
	if requested == resolved {
		return "digest"
	}
	repo, _, _ := strings.Cut(resolved, "@")
	tag, ok := strings.CutPrefix(requested, repo+":")
	if ok && tagPattern.MatchString(tag) {
		return "tag"
	}
	return "unverified"
}

// containerd passes a slice:prefix:id tuple to runc for systemd and an
// absolute cgroup path for cgroupfs. Only accept a fully reconstructed
// leaf for this exact Pod UID and container ID. Never join an arbitrary
// OCI value to /sys/fs/cgroup.
type CgroupPath struct {
	Kernel, OCI, QoS string
	Systemd          bool
}

func CgroupPaths(uid, id string) []CgroupPath {
	if !uidPattern.MatchString(uid) || !idPattern.MatchString(id) {
		return nil
	}
	paths := make([]CgroupPath, 0, 6)
	for _, qos := range []string{"Burstable", "BestEffort", "Guaranteed"} {
		component := strings.ToLower(qos)
		fs, dir, slice := "/kubepods/", "/kubepods.slice/", "kubepods"
		if qos != "Guaranteed" {
			fs += component + "/"
			slice += "-" + component
			dir += slice + ".slice/"
		}
		leaf := fs + "pod" + uid + "/" + id
		pod := slice + "-pod" + strings.ReplaceAll(uid, "-", "_") + ".slice"
		paths = append(paths,
			CgroupPath{Kernel: leaf, OCI: leaf, QoS: qos},
			CgroupPath{Kernel: dir + pod + "/cri-containerd-" + id + ".scope", OCI: pod + ":cri-containerd:" + id, QoS: qos, Systemd: true})
	}
	return paths
}

func Lookup(uid, id, oci string) (CgroupPath, bool) {
	for _, leaf := range CgroupPaths(uid, id) {
		if leaf.OCI == oci {
			return leaf, true
		}
	}
	return CgroupPath{}, false
}

// The three shared namespace paths must use the same sandbox process.
func SandboxNamespace(path, kind, pid string) (string, bool) {
	m := namespacePath.FindStringSubmatch(path)
	if len(m) != 3 || m[2] != kind || pid != "" && m[1] != pid {
		return "", false
	}
	return m[1], true
}
