package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const (
	cri     = "io.kubernetes.cri."
	ns      = "motion-runtime"
	state   = "/run/cmotion"
	bundles = "/run/k3s/containerd/io.containerd.runtime.v2.task/k8s.io"
	root    = "/run/containerd/runc/k8s.io"
	runc    = "/bin/runc"
)

var (
	idPattern     = regexp.MustCompile("^[0-9a-f]{64}$")
	uidPattern    = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
	imagePattern  = regexp.MustCompile("^[a-z0-9./_:-]+@sha256:[0-9a-f]{64}$")
	tagPattern    = regexp.MustCompile("^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$")
	namespacePath = regexp.MustCompile("^/proc/([1-9][0-9]*)/ns/(ipc|net|uts)$")
	logFile       = regexp.MustCompile("^[0-9a-f]{8}$")
	pvDirectory   = regexp.MustCompile("^volumes/kubernetes.io~csi/[a-z0-9][-a-z0-9.]{0,252}/mount$")
)

type object = map[string]any
type spec struct {
	raw                      object
	annotations              object
	name, uid, sandbox, kind string
	group                    *reservation
}
type profile struct {
	ConfigDigest string `json:"configDigest,omitempty"`
	QoS          string `json:"qos"`
	LocalPV      string `json:"localPV,omitempty"`
	CSI          bool   `json:"csi,omitempty"`
	UID          string `json:"uid"`
	Pod          string `json:"pod"`
	Container    string `json:"container"`
	Image        string `json:"image"`
	Digest       string `json:"digest"`
}

// Kubelet's cgroupfs driver uses the root as the Guaranteed parent.
// Demand the exact leaf. The adapter never trusts an arbitrary OCI path
// as a filename for cgroup control or as evidence of retirement.
var qosParents = [...]struct{ class, prefix string }{
	{"Burstable", "/kubepods/burstable/pod"},
	{"BestEffort", "/kubepods/besteffort/pod"},
	{"Guaranteed", "/kubepods/pod"},
}

func (s spec) leaf(id string) (path, class string, err error) {
	linux, _ := s.raw["linux"].(object)
	if idPattern.MatchString(id) && uidPattern.MatchString(s.uid) {
		for _, parent := range qosParents {
			want := parent.prefix + s.uid + "/" + id
			if linux["cgroupsPath"] == want {
				return want, parent.class, nil
			}
		}
	}
	return "", "", errors.New("unexpected cgroup path")
}

func (s spec) dir() string {
	d := filepath.Join(state, s.uid)
	if s.group != nil {
		return filepath.Join(d, s.group.slot)
	}
	return d
}
func (s spec) conf() string { return filepath.Join(s.dir(), "restore.conf") }

func (s spec) credentials() (string, string, error) {
	process, _ := s.raw["process"].(object)
	user, _ := process["user"].(object)
	uid, _ := user["uid"].(json.Number)
	gid, _ := user["gid"].(json.Number)
	for _, number := range []json.Number{uid, gid} {
		if id, err := strconv.ParseUint(number.String(), 10, 32); err != nil || id == 0 || id == 1<<32-1 {
			return "", "", errors.New("requires an explicit non-root UID and GID")
		}
	}
	return uid.String(), gid.String(), nil
}

func parseSpec(data []byte, id string) (spec, error) {
	var s spec
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if !json.Valid(data) || dec.Decode(&s.raw) != nil || !idPattern.MatchString(id) {
		return s, errors.New("invalid OCI bundle")
	}
	a, _ := s.raw["annotations"].(object)
	s.annotations = a
	s.uid, _ = a[cri+"sandbox-uid"].(string)
	s.name, _ = a[cri+"sandbox-name"].(string)
	s.sandbox, _ = a[cri+"sandbox-id"].(string)
	s.kind, _ = a[cri+"container-type"].(string)
	if a[cri+"sandbox-namespace"] != ns || !uidPattern.MatchString(s.uid) || s.name == "" || !idPattern.MatchString(s.sandbox) {
		return s, errors.New("runtime restricted to identified motion-runtime Pods")
	}
	switch s.kind {
	case "sandbox":
		if id != s.sandbox || a[cri+"container-name"] != nil {
			return s, errors.New("sandbox identity mismatch")
		}
	case "container":
		if id == s.sandbox {
			return s, errors.New("container identity mismatch")
		}
	default:
		return s, errors.New("unknown CRI container type")
	}
	return s, nil
}

// Source-only normalization. The trusted driver supplies the running image
// observed in both Pod status and CRI inspect. Never resolve a tag afresh.
// An application create/start always calls fingerprint directly.
func (s spec) sourceProfile(id, resolved string) (profile, error) {
	image, _ := s.annotations[cri+"image-name"].(string)
	if !imagePattern.MatchString(resolved) {
		return profile{}, errors.New("missing running image digest")
	}
	if image != resolved {
		repo, _, _ := strings.Cut(resolved, "@")
		tag, ok := strings.CutPrefix(image, repo+":")
		if !ok || !tagPattern.MatchString(tag) {
			return profile{}, errors.New("running image differs from the source repository or pinned digest")
		}
		s.annotations[cri+"image-name"] = resolved
		defer func() { s.annotations[cri+"image-name"] = image }()
	}
	return s.fingerprint(id)
}

// Fingerprint the entire OCI spec after normalizing only the fields created
// afresh by this version of K3s. Work on a private copy. In particular the
// command, image digest, security context, resource limits, hostname, mount
// destinations, flags, namespace types and environment must survive unchanged.
func (s spec) fingerprint(id string) (profile, error) {
	b, _ := json.Marshal(s.raw)
	c, err := parseSpec(b, id)
	if err != nil {
		return profile{}, err
	}
	a := c.annotations
	image, _ := a[cri+"image-name"].(string)
	container, _ := a[cri+"container-name"].(string)
	if s.kind != "container" || !imagePattern.MatchString(image) || container == "" {
		return profile{}, errors.New("requires a digest-pinned application container")
	}
	if x, ok := a["org.criu.config"]; ok && x != s.conf() {
		return profile{}, errors.New("unexpected CRIU configuration")
	}
	for _, k := range []string{cri + "sandbox-id", cri + "sandbox-uid", cri + "sandbox-name", "org.criu.config"} {
		delete(a, k)
	}
	fs, _ := c.raw["root"].(object)
	proc, _ := c.raw["process"].(object)
	if _, _, err := s.credentials(); err != nil {
		return profile{}, err
	}
	caps, _ := proc["capabilities"].(object)
	if fs["path"] != "rootfs" || fs["readonly"] != true || proc["noNewPrivileges"] != true || proc["terminal"] == true || caps == nil || len(caps) != 0 || c.raw["hooks"] != nil {
		return profile{}, errors.New("requires nonroot, no capabilities, no hooks, no terminal and a read-only root")
	}
	env, _ := proc["env"].([]any)
	values := make([]string, 0, len(env))
	seen := map[string]bool{}
	for _, v := range env {
		str, _ := v.(string)
		k, _, ok := strings.Cut(str, "=")
		if !ok || k == "" || seen[k] {
			return profile{}, errors.New("ambiguous environment")
		}
		seen[k] = true
		values = append(values, str)
	}
	slices.Sort(values)
	proc["env"] = values
	linux, _ := c.raw["linux"].(object)
	_, qos, err := c.leaf(id)
	if err != nil {
		return profile{}, err
	}
	linux["cgroupsPath"] = qos
	spaces, _ := linux["namespaces"].([]any)
	want := map[string]string{"mount": "", "pid": "", "cgroup": "", "ipc": "ipc", "uts": "uts", "network": "net"}
	var pid string
	for _, entry := range spaces {
		n, _ := entry.(object)
		typ, _ := n["type"].(string)
		external, ok := want[typ]
		if !ok {
			return profile{}, errors.New("unexpected namespace")
		}
		delete(want, typ)
		if external == "" {
			if n["path"] != nil {
				return profile{}, errors.New("shared PID, mount or cgroup namespace")
			}
			continue
		}
		path, _ := n["path"].(string)
		m := namespacePath.FindStringSubmatch(path)
		if len(m) != 3 || m[2] != external || pid != "" && m[1] != pid {
			return profile{}, errors.New("inconsistent external sandbox namespaces")
		}
		pid = m[1]
		delete(n, "path")
	}
	if len(want) != 0 {
		return profile{}, errors.New("missing OCI namespaces")
	}
	mounts, _ := c.raw["mounts"].([]any)
	var localPV, config string
	var csi bool
	destinations := make(map[string]bool)
	for _, entry := range mounts {
		m, _ := entry.(object)
		dest, _ := m["destination"].(string)
		src, _ := m["source"].(string)
		if dest == "" || destinations[dest] {
			return profile{}, errors.New("ambiguous mount")
		}
		destinations[dest] = true
		if m["type"] != "bind" {
			expected := map[string]string{"/proc": "proc", "/dev": "tmpfs", "/dev/pts": "devpts", "/dev/mqueue": "mqueue", "/sys": "sysfs", "/sys/fs/cgroup": "cgroup"}
			if src == "" || expected[dest] != src || m["type"] != src {
				return profile{}, errors.New("unqualified mount type")
			}
			continue
		}
		podDir := "/var/lib/kubelet/pods/" + s.uid + "/"
		switch dest {
		case "/config":
			if container != "redis" || s.group != nil || configMount(m, podDir) != nil {
				return profile{}, errConfig
			}
			config, err = configAt(s.uid)
			if err != nil {
				return profile{}, err
			}
			m["source"] = configVolume
			continue
		case "/etc/hosts":
			if src != podDir+"etc-hosts" {
				return profile{}, errors.New("unexpected hosts mount")
			}
		case "/dev/termination-log":
			if filepath.Clean(src) != src || filepath.Dir(src) != podDir+"containers/"+container || !logFile.MatchString(filepath.Base(src)) {
				return profile{}, errors.New("unexpected termination log")
			}
		case "/etc/hostname", "/etc/resolv.conf", "/dev/shm":
			root := "/var/lib/rancher/k3s/agent/containerd"
			if dest == "/dev/shm" {
				root = "/run/k3s/containerd"
			}
			if src != root+"/io.containerd.grpc.v1.cri/sandboxes/"+s.sandbox+"/"+filepath.Base(dest) {
				return profile{}, errors.New("unexpected sandbox mount")
			}
		case "/data", "/var/lib/postgresql/data":
			if (container == "postgres") != (dest == "/var/lib/postgresql/data") || csi || localPV != "" {
				return profile{}, errors.New("unexpected or repeated data mount")
			}
			// Only these two dedicated local volumes may change PV name.
			// The destination ticket pins the new, separately verified PV.
			localDir := podDir + "volumes/kubernetes.io~local-volume/"
			if src == localDir+"cmotion-worker-a" || src == localDir+"cmotion-worker-b" {
				localPV = filepath.Base(src)
				m["source"] = "volumes/kubernetes.io~local-volume/"
				continue
			}
			// Keep the PV name in the digest. Only the Pod UID changes.
			if !strings.HasPrefix(src, podDir) || !pvDirectory.MatchString(strings.TrimPrefix(src, podDir)) || filepath.Clean(src) != src {
				return profile{}, errors.New("unexpected CSI mount")
			}
			m["source"] = strings.TrimPrefix(src, podDir)
			csi = true
			continue
		default:
			return profile{}, errors.New("unqualified bind mount")
		}
		delete(m, "source")
	}
	b, err = json.Marshal(c.raw)
	if err != nil {
		return profile{}, err
	}
	return profile{QoS: qos, ConfigDigest: config, LocalPV: localPV, CSI: csi, UID: s.uid, Pod: s.name, Container: container, Image: image, Digest: fmt.Sprintf("%x", sha256.Sum256(b))}, nil
}
