package ocistatus_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus/testfixture"
)

var target = ocistatus.Target{UID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", ID: strings.Repeat("1", 64), Sandbox: strings.Repeat("2", 64),
	Namespace: "sales", Name: "store-0", Container: "db", Image: "registry:5000/sales/db@sha256:" + strings.Repeat("a", 64), StartedAt: 1}

func read(t *testing.T, spec string) ocistatus.Receipt {
	t.Helper()
	now := time.Now()
	r, err := ocistatus.Inspect([]byte(spec), target, now)
	if err != nil || !r.Valid(target) || !r.Fresh(now) {
		t.Fatal(err)
	}
	return r
}

func TestStoredSpec(t *testing.T) {
	spec := testfixture.Spec(target)
	r := read(t, spec)
	want := ocistatus.Facts{ImageSource: "digest", CgroupDriver: "cgroupfs", QoS: "Burstable", SandboxLayout: true, NonRoot: true,
		ReadOnlyRoot: true, NoCapabilities: true, NoNewPrivileges: true, Seccomp: true, SystemMounts: 6, SandboxMounts: 5}
	if r.Facts != want || r.ImageKey != ocistatus.ImageKey(target.Image) || r.AccountKey != ocistatus.AccountKey(999, 999) || r.MountKey != ocistatus.MountKey(nil) {
		t.Fatal(r.Facts)
	}
	if r.Fresh(time.Now().Add(121*time.Second)) || r.Fresh(time.Now().Add(-6*time.Second)) {
		t.Fatal("stale or future receipt")
	}
	foreign := target
	foreign.StartedAt++
	if r.Valid(foreign) {
		t.Fatal("foreign receipt")
	}
	body, _ := json.MarshalIndent(r, "", "  ")
	var decoded ocistatus.Receipt
	if json.Unmarshal(body, &decoded) != nil || decoded != r {
		t.Fatal("lossy round trip")
	}
	for _, private := range []string{"hidden", "secret", "private", "/var", "/proc", target.Image, target.UID} {
		if strings.Contains(string(body), private) {
			t.Fatal("leaked private field")
		}
	}
	for _, s := range []string{
		strings.Replace(spec, "sales", "other", 1), strings.Replace(spec, "store-0", "new", 1), strings.Replace(spec, target.Sandbox, target.ID, 1),
		strings.Replace(spec, `"gid":999`, `"group":999`, 1), strings.Replace(spec, "container-type", "container-disabled", 1),
		strings.Replace(spec, "cri.image-name", "cri.missing", 1), spec[:12], `{}`,
	} {
		if _, err := ocistatus.Inspect([]byte(s), target, time.Now()); err == nil {
			t.Fatal("incomplete or inconsistent OCI accepted")
		}
	}
	for _, changed := range []string{`"hooks":null,`, `"Hooks":false,`, `"hooks":false,"hooks":false,`, "", `"extra":0,`} {
		raw, _ := json.Marshal(r)
		if json.Unmarshal([]byte(strings.Replace(string(raw), `"hooks":false,`, changed, 1)), &decoded) == nil {
			t.Fatal("ambiguous wire fields")
		}
	}
}

func TestStoredLayouts(t *testing.T) {
	spec := testfixture.Spec(target)
	for _, g := range ocistatus.CgroupPaths(target.UID, target.ID) {
		updated := strings.Replace(spec, "/kubepods/burstable/pod"+target.UID+"/"+target.ID, g.OCI, 1)
		r := read(t, updated)
		if g.Systemd != (r.CgroupDriver == "systemd") || g.QoS != r.QoS {
			t.Fatal(g, r.Facts)
		}
	}
	for _, test := range []struct {
		old, new string
		check    func(ocistatus.Receipt) bool
	}{
		{target.Image, "registry:5000/sales/db:stable", func(r ocistatus.Receipt) bool { return r.ImageSource == "tag" }},
		{target.Image, "registry:5000/sales/another:stable", func(r ocistatus.Receipt) bool { return r.ImageSource == "unverified" }},
		{"/proc/33/ns/ipc", "/proc/45/ns/ipc", func(r ocistatus.Receipt) bool { return !r.SandboxLayout }},
		{`"type":"pid"`, `"type":"pid","path":"/proc/33/ns/pid"`, func(r ocistatus.Receipt) bool { return !r.SandboxLayout }},
		{`"type":"mount"`, `"type":"cgroup"`, func(r ocistatus.Receipt) bool { return !r.SandboxLayout }},
		{"/kubepods/", "/other/", func(r ocistatus.Receipt) bool { return r.CgroupDriver == "unknown" }},
		{`"uid":999`, `"uid":0`, func(r ocistatus.Receipt) bool { return !r.NonRoot }},
		{`"capabilities":{}`, `"capabilities":{"bounding":["CAP_NET_BIND_SERVICE"]}`, func(r ocistatus.Receipt) bool { return !r.NoCapabilities }},
		{`"linux":{`, `"hooks":{},"linux":{"devices":[{}],"uidMappings":[{}],`, func(r ocistatus.Receipt) bool { return r.Hooks && r.Devices && r.IDMappings }},
		{"aa00ee44", "../link", func(r ocistatus.Receipt) bool { return r.OtherMounts == 1 }},
		{"aa00ee44", "aaaaaaaaa", func(r ocistatus.Receipt) bool { return r.OtherMounts == 1 }},
		{`"destination":"/dev"`, `"destination":"/proc"`, func(r ocistatus.Receipt) bool { return r.OtherMounts == 1 }},
	} {
		r := read(t, strings.Replace(spec, test.old, test.new, 1))
		if !test.check(r) {
			t.Fatal(test.old, r.Facts)
		}
	}
}

func TestVolumeIdentity(t *testing.T) {
	for _, kind := range []string{"local-volume", "nfs", "csi", "projected", "configmap", "secret", "downward-api", "empty-dir"} {
		src := "/var/lib/kubelet/pods/" + target.UID + "/volumes/kubernetes.io~" + kind + "/input"
		if kind == "csi" {
			src += "/mount"
		}
		entry := `{"destination":"/input","type":"bind","source":"` + src + `","options":["rbind","ro"]},`
		spec := strings.Replace(testfixture.Spec(target), `"mounts":[`, `"mounts":[`+entry, 1)
		r := read(t, spec)
		if r.VolumeMounts != 1 || r.OtherMounts != 0 || r.MountKey != ocistatus.MountKey([]ocistatus.VolumeMount{{Kind: kind, Name: "input", Destination: "/input", ReadOnly: true}}) {
			t.Fatal(kind, r.Facts)
		}
		for _, invalid := range []string{
			strings.Replace(spec, src, src+"/anything", 1), strings.Replace(spec, src, "/foreign/private", 1),
			strings.Replace(spec, `"ro"`, `"ro","rw"`, 1), strings.Replace(spec, `"ro"`, `"rshared"`, 1), strings.Replace(spec, `"ro"`, `"rslave"`, 1),
		} {
			if r := read(t, invalid); r.OtherMounts != 1 || r.VolumeMounts != 0 {
				t.Fatal("unsupported mount accepted", kind)
			}
		}
	}
}
