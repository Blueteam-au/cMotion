package ocistatus

import (
	"path"
	"regexp"
	"slices"
	"strings"
)

type mount struct {
	Destination, Source, Type string
	Options                   []string
}

type VolumeMount struct {
	Kind, Name, Destination string
	ReadOnly                bool
}

// MountKey compares the complete set independent of bind ordering. Input
// includes the PV name for claims, or the Pod volume name for file inputs.
func MountKey(mounts []VolumeMount) string {
	keys := make([]string, 0, len(mounts))
	for _, m := range mounts {
		keys = append(keys, key("bind", m))
	}
	slices.Sort(keys)
	return key("volumes", keys)
}

var terminationLog = regexp.MustCompile("^[0-9a-f]{8}$")
var volumePath = regexp.MustCompile(`^volumes/kubernetes.io~(csi|local-volume|nfs|empty-dir|projected|secret|configmap|downward-api)/([a-z0-9][-a-z0-9.]{0,252})(/mount)?$`)

func (r *Receipt) classifyMounts(t Target, mounts []mount) {
	system := map[string]string{"/proc": "proc", "/dev": "tmpfs", "/dev/pts": "devpts", "/dev/mqueue": "mqueue", "/sys": "sysfs", "/sys/fs/cgroup": "cgroup"}
	seen := make(map[string]bool)
	podDir := "/var/lib/kubelet/pods/" + t.UID + "/"
	var volumes []VolumeMount
	for _, m := range mounts {
		d, src := m.Destination, m.Source
		if !path.IsAbs(d) || path.Clean(d) != d || seen[d] || src == "" || path.Clean(src) != src {
			r.OtherMounts++
			continue
		}
		seen[d] = true
		if m.Type != "bind" {
			if system[d] == src && m.Type == src {
				r.SystemMounts++
			} else {
				r.OtherMounts++
			}
			continue
		}
		sandbox := false
		switch d {
		case "/etc/hosts":
			sandbox = src == podDir+"etc-hosts"
		case "/dev/termination-log":
			sandbox = path.Dir(src) == podDir+"containers/"+t.Container && terminationLog.MatchString(path.Base(src))
		case "/etc/hostname", "/etc/resolv.conf", "/dev/shm":
			suffix := "/io.containerd.grpc.v1.cri/sandboxes/" + t.Sandbox + "/" + path.Base(d)
			if d == "/dev/shm" {
				sandbox = src == "/run/k3s/containerd"+suffix || src == "/run/containerd"+suffix
			} else {
				sandbox = src == "/var/lib/rancher/k3s/agent/containerd"+suffix || src == "/var/lib/containerd"+suffix
			}
		default:
			rel, ok := strings.CutPrefix(src, podDir)
			match := volumePath.FindStringSubmatch(rel)
			ro := slices.Contains(m.Options, "ro")
			if ok && len(match) == 4 && (match[1] == "csi") == (match[3] != "") &&
				!(ro && slices.Contains(m.Options, "rw")) && !slices.ContainsFunc(m.Options, sharedPropagation) {
				volumes = append(volumes, VolumeMount{Kind: match[1], Name: match[2], Destination: d, ReadOnly: ro})
				continue
			}
		}
		if sandbox {
			r.SandboxMounts++
		} else {
			r.OtherMounts++
		}
	}
	r.VolumeMounts = len(volumes)
	r.MountKey = MountKey(volumes)
}

func sharedPropagation(option string) bool {
	switch option {
	case "rshared", "shared", "rslave", "slave":
		return true
	}
	return false
}
