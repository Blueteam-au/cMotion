package ocistatus

import (
	"encoding/json"
	"math"
	"time"
)

type namespace struct {
	Type string
	Path *string
}
type specification struct {
	Annotations map[string]string
	Root        struct {
		Path     string
		Readonly bool
	}
	Process struct {
		User                          struct{ UID, GID *uint32 }
		Capabilities                  map[string][]string
		Terminal, NoNewPrivileges     bool
		ApparmorProfile, SelinuxLabel string
	}
	Hooks *struct{}
	Linux struct {
		CgroupsPath                       string
		Namespaces                        []namespace
		UIDMappings, GIDMappings, Devices []struct{}
		Seccomp                           *struct{}
	}
	Mounts []mount
}

func sandboxKey(sandbox string, entries []namespace) string {
	want := map[string]string{"mount": "", "pid": "", "cgroup": "", "network": "net", "ipc": "ipc", "uts": "uts"}
	var pid string
	for _, e := range entries {
		kind, ok := want[e.Type]
		if !ok || (kind == "") != (e.Path == nil) {
			return ""
		}
		delete(want, e.Type)
		if kind != "" {
			pid, ok = SandboxNamespace(*e.Path, kind, pid)
			if !ok {
				return ""
			}
		}
	}
	if len(want) != 0 {
		return ""
	}
	return key("sandbox", sandbox, pid)
}

// Inspect reads only the stored spec. No pathname in this data is opened.
// Missing task identity is an error. Unsupported layouts produce facts so a
// caller can explain a refusal without leaking a command, environment or path.
func Inspect(data []byte, t Target, now time.Time) (Receipt, error) {
	var s specification
	if json.Unmarshal(data, &s) != nil || !uidPattern.MatchString(t.UID) || !idPattern.MatchString(t.ID) ||
		!idPattern.MatchString(t.Sandbox) || t.ID == t.Sandbox || t.StartedAt <= 0 || t.Namespace == "" || t.Name == "" ||
		t.Container == "" || t.Image == "" || s.Root.Path == "" || s.Process.User.UID == nil || s.Process.User.GID == nil ||
		len(s.Mounts) == 0 || len(s.Linux.Namespaces) == 0 {
		return Receipt{}, errSpec
	}
	const cri = "io.kubernetes.cri."
	a := s.Annotations
	image := a[cri+"image-name"]
	if image == "" || a[cri+"sandbox-uid"] != t.UID || a[cri+"sandbox-name"] != t.Name ||
		a[cri+"sandbox-namespace"] != t.Namespace || a[cri+"container-name"] != t.Container ||
		a[cri+"sandbox-id"] != t.Sandbox || a[cri+"container-type"] != "container" {
		return Receipt{}, errSpec
	}
	p, l := s.Process, s.Linux
	uid, gid := *p.User.UID, *p.User.GID
	r := Receipt{ObservedAtMS: now.UnixMilli(), ImageKey: ImageKey(image), AccountKey: AccountKey(int64(uid), int64(gid)),
		NamespaceKey: sandboxKey(t.Sandbox, l.Namespaces)}
	r.Facts = Facts{
		ImageSource: ImageSource(image, t.Image), CgroupDriver: "unknown", SandboxLayout: r.NamespaceKey != "",
		NonRoot:      uid != 0 && gid != 0 && uid != math.MaxUint32 && gid != math.MaxUint32,
		ReadOnlyRoot: s.Root.Readonly && s.Root.Path == "rootfs", NoNewPrivileges: p.NoNewPrivileges,
		NoCapabilities: p.Capabilities != nil && len(p.Capabilities) == 0, Terminal: p.Terminal,
		Hooks: s.Hooks != nil, Devices: len(l.Devices) != 0, IDMappings: len(l.UIDMappings)+len(l.GIDMappings) != 0,
		Seccomp: l.Seccomp != nil, AppArmor: p.ApparmorProfile != "", SELinux: p.SelinuxLabel != "",
	}
	if g, ok := Lookup(t.UID, t.ID, l.CgroupsPath); ok {
		r.CgroupDriver, r.QoS = "cgroupfs", g.QoS
		if g.Systemd {
			r.CgroupDriver = "systemd"
		}
	}
	r.classifyMounts(t, s.Mounts)
	r.Checksum = r.checksum(t)
	if !r.Valid(t) {
		return Receipt{}, errSpec
	}
	return r, nil
}
