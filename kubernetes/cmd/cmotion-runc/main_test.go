package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

const srcUID = "00000000-1111-2222-3333-444444444444"
const dstUID = "00000000-1111-2222-3333-555555555555"

var cid = strings.Repeat("a", 64)

func bundle(uid string) string {
	return fmt.Sprintf(`{
		"root":{"path":"rootfs","readonly":true},
		"process":{"args":["run"],"env":["A=1","B=2"],"user":{"uid":999,"gid":999},"noNewPrivileges":true,"capabilities":{}},
		"annotations":{"io.kubernetes.cri.sandbox-namespace":"motion-runtime","io.kubernetes.cri.sandbox-name":"example",
			"io.kubernetes.cri.sandbox-uid":"%[1]s","io.kubernetes.cri.sandbox-id":"%[2]s","io.kubernetes.cri.container-type":"container",
			"io.kubernetes.cri.container-name":"server","io.kubernetes.cri.image-name":"example.com/lib/server@sha256:%[2]s"},
		"linux":{"cgroupsPath":"/kubepods/burstable/pod%[1]s/%[3]s","namespaces":[
			{"type":"pid"},{"type":"mount"},{"type":"cgroup"},{"type":"network","path":"/proc/44/ns/net"},
			{"type":"ipc","path":"/proc/44/ns/ipc"},{"type":"uts","path":"/proc/44/ns/uts"}]},
		"mounts":[{"type":"bind","source":"/var/lib/kubelet/pods/%[1]s/volumes/kubernetes.io~csi/disk/mount","destination":"/data"}]}`,
		uid, strings.Repeat("b", 64), cid)
}
func contract(raw string) (profile, error) {
	s, err := parseSpec([]byte(raw), cid)
	if err != nil {
		return profile{}, err
	}
	return s.fingerprint(cid)
}

func TestCgroupClassPinnedToRuntimeTicket(t *testing.T) {
	profiles := map[string]bool{}
	for prefix, class := range map[string]string{
		"/kubepods/": "Guaranteed", "/kubepods/burstable/": "Burstable", "/kubepods/besteffort/": "BestEffort",
	} {
		rewrite := func(uid string) string {
			return strings.Replace(bundle(uid), "/kubepods/burstable/", prefix, 1)
		}
		got, err := contract(rewrite(srcUID))
		if err != nil || got.QoS != class || profiles[got.Digest] {
			t.Fatal("ambiguous cgroup class", got, err)
		}
		profiles[got.Digest] = true
		got.UID = dstUID
		task, err := contract(rewrite(dstUID))
		if err != nil || (ticket{Target: got, SourceUID: srcUID}).validate(task) != nil {
			t.Fatal("compatible class rejected", class, err)
		}
	}
	for _, prefix := range []string{"/kubepods/guaranteed/", "/kubepods/../kubepods/", "/bad/", "/kubepods//"} {
		if _, err := contract(strings.Replace(bundle(srcUID), "/kubepods/burstable/", prefix, 1)); err == nil {
			t.Fatal("unexpected cgroup parent", prefix)
		}
	}
}

func TestTicket(t *testing.T) {
	source, err := contract(bundle(srcUID))
	if err != nil {
		t.Fatal(err)
	}
	raw := strings.ReplaceAll(bundle(dstUID), "/proc/44/", "/proc/77/")
	raw = strings.Replace(raw, `"A=1","B=2"`, `"B=2","A=1"`, 1)
	dest, err := contract(raw)
	if err != nil {
		t.Fatal(err)
	}
	expected := source
	expected.UID = dstUID
	auth := ticket{Target: expected, SourceUID: srcUID}
	if err = auth.validate(dest); err != nil {
		t.Fatal(err)
	}
	if err = auth.validate(source); err == nil {
		t.Fatal("ticket accepted source")
	}
	for _, change := range [][2]string{
		{"run", "wrong"}, {"A=1", "A=2"}, {"disk", "different"}, {"example", "different"}, {"server", "replacement"},
		{"motion-runtime", "other"}, {dstUID, "../x"}, {"/77/ns/net", "/90/ns/net"}, {"readonly\":true", "readonly\":false"},
		{"999", "0"}, {"@sha256:", ":latest"}, {"noNewPrivileges\":true", "noNewPrivileges\":false"},
		{"capabilities\":{}", "capabilities\":{\"effective\":[\"CAP_SYS_ADMIN\"]}"}, {"B=2", "A=2"},
		{"/data", "/etc"}, {"kubernetes.io~csi", "hostpath"}, {"burstable", "besteffort"}, {"\"pid\"", "\"user\""},
	} {
		bad := strings.ReplaceAll(raw, change[0], change[1])
		if bad == raw {
			t.Fatal("invalid test", change)
		}
		if got, e := contract(bad); e == nil && auth.validate(got) == nil {
			t.Errorf("accepted %v", change)
		}
	}
}

func TestTCPReservation(t *testing.T) {
	volume, err := contract(bundle(dstUID))
	if err != nil || !volume.CSI {
		t.Fatal("missing CSI mount in profile", err)
	}
	volume.Container = "redis"
	target := volume
	target.CSI = false
	reservation := ticket{Target: target, SourceUID: srcUID, SessionIP: "10.80.2.21"}
	if err := reservation.validate(target); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*ticket){
		func(t *ticket) { t.SessionIP = "10.42.0.3" },
		func(t *ticket) { t.SourceUID = dstUID },
		func(t *ticket) { t.Target.Container = "memcached" },
		func(t *ticket) { t.Target.LocalPV = "cmotion-worker-a" },
		func(t *ticket) { t.Target = volume },
	} {
		bad := reservation
		edit(&bad)
		if bad.validate(bad.Target) == nil {
			t.Fatal("accepted unsupported session", bad)
		}
	}
}

func TestProcessTreeReservation(t *testing.T) {
	p, err := contract(bundle(dstUID))
	if err != nil {
		t.Fatal(err)
	}
	p.Container = "redis"
	tc := ticket{SourceUID: srcUID, Target: p, Tree: tasktree.Receipt{Count: 2, Digest: strings.Repeat("a", 64)}}
	if (tc.validate(p) == nil) != treeSupported {
		t.Fatal("unexpected task tree capability")
	}
	for _, change := range []func(*ticket){
		func(t *ticket) { t.Tree.Count = 1 },
		func(t *ticket) { t.Tree.Digest = "bad" },
		func(t *ticket) { t.Target.Container = "memcached" },
		func(t *ticket) { t.Target.CSI = false; t.SessionIP = "10.80.2.21" },
	} {
		bad := tc
		change(&bad)
		if bad.validate(bad.Target) == nil {
			t.Fatal("unsafe process tree", bad)
		}
	}
}

func TestDatabaseNeedsVerifiedMountAndTree(t *testing.T) {
	const home = "/var/lib/postgresql/data"
	raw := strings.Replace(bundle(dstUID), `"server"`, `"postgres"`, 1)
	p, err := contract(strings.Replace(raw, `"/data"`, `"`+home+`"`, 1))
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		raw,
		strings.Replace(bundle(dstUID), `"/data"`, `"`+home+`"`, 1),
		strings.Replace(strings.Replace(raw, `"/data"`, `"`+home+`"`, 1),
			"volumes/kubernetes.io~csi/disk/mount", "volumes/kubernetes.io~local-volume/unknown", 1),
	} {
		if _, err := contract(bad); err == nil {
			t.Fatal("unqualified database mount")
		}
	}
	tc := ticket{SourceUID: srcUID, Target: p, Tree: tasktree.Receipt{Count: 7, Digest: strings.Repeat("a", 64)}}
	if (tc.validate(p) == nil) != treeSupported {
		t.Fatal("unexpected database capability")
	}
	tc.Tree.Count = 6
	if tc.validate(p) == nil {
		t.Fatal("partial server tree")
	}
	tc.Tree.Count = 7
	tc.Target.CSI = false
	if tc.validate(tc.Target) == nil {
		t.Fatal("missing database mount")
	}
	local, err := contract(strings.Replace(strings.Replace(raw, `"/data"`, `"`+home+`"`, 1),
		"volumes/kubernetes.io~csi/disk/mount", "volumes/kubernetes.io~local-volume/cmotion-worker-b", 1))
	tc.Target = local
	if err != nil || local.LocalPV != "cmotion-worker-b" || (tc.validate(local) == nil) != treeSupported {
		t.Fatal("local database capability mismatch", err)
	}
	tc.Target.CSI = true
	if tc.validate(tc.Target) == nil {
		t.Fatal("ambiguous storage")
	}
}

func TestNoFallback(t *testing.T) {
	for _, bad := range [][]string{
		{"run", "id"}, {"create", "--bundle", "/tmp", "id"},
		{"--root", root, "--log", "log", "--log-format", "json", "run", cid},
		{"--root", root, "--log", "log", "--log-format", "json", "create", "--bundle", "/other", "--pid-file", "init.pid", cid},
		{"--root", root, "--log", "log", "--log-format", "json", "start", "../foo"},
		{"cmotion-profile", "../a"}, {"cmotion-receive", "../a", "final"},
	} {
		if run(bad) == nil {
			t.Fatal(bad)
		}
	}
	if _, err := parseSpec([]byte(strings.Replace(bundle(srcUID), `type":"container`, `type":"sandbox`, 1)), cid); err == nil {
		t.Fatal("forged sandbox")
	}
}

func TestLayers(t *testing.T) {
	t.Run("blocks", func(t *testing.T) { testLayers(t, "") })
	t.Run("pages", func(t *testing.T) { testLayers(t, "-pages") })
}

func testLayers(t *testing.T, suffix string) {
	base := t.TempDir()
	src, dst := filepath.Join(base, "a", cid), filepath.Join(base, "b", cid)
	if err := os.MkdirAll(dst, 0700); err != nil {
		t.Fatal(err)
	}
	var first int64
	for _, round := range []string{"initial", "delta", "final"} {
		dir := filepath.Join(src, round)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		for name, value := range map[string]string{"inventory.img": "image", "pstree.img": "tasks", "pages-1.img": strings.Repeat("a", 16384) + round,
			"descriptors.json": `["/dev/null","pipe:[1]","pipe:[2]"]`} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0600); err != nil {
				t.Fatal(err)
			}
		}
		var frame, reply bytes.Buffer
		if err := layer(src, "cmotion-send"+suffix, round, nil, &frame); err != nil {
			t.Fatal(err)
		}
		raw := frame.Bytes()
		if suffix != "" && layer(dst, "cmotion-receive", round, bytes.NewReader(raw), io.Discard) == nil {
			t.Fatal("accepted a page-indexed frame under the original format")
		}
		if layer(dst, "cmotion-receive"+suffix, round, io.MultiReader(bytes.NewReader(raw), bytes.NewReader(raw)), io.Discard) == nil {
			t.Fatal("concatenated frames accepted")
		}
		message, err := native.Receive(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		digest := message.ImageDigest
		message.ImageDigest = cid
		var corrupt bytes.Buffer
		if err = native.Send(&corrupt, message); err != nil {
			t.Fatal(err)
		}
		if layer(dst, "cmotion-receive"+suffix, round, &corrupt, io.Discard) == nil {
			t.Fatal("corrupt layer accepted")
		}
		message.ImageDigest = digest
		message.Bytes++
		corrupt.Reset()
		if err = native.Send(&corrupt, message); err != nil {
			t.Fatal(err)
		}
		if layer(dst, "cmotion-receive"+suffix, round, &corrupt, io.Discard) == nil {
			t.Fatal("invalid receipt accepted")
		}
		if err = layer(dst, "cmotion-receive"+suffix, round, &frame, &reply); err != nil {
			t.Fatal(err)
		}
		var r receipt
		if json.Unmarshal(reply.Bytes(), &r) != nil || r.Digest != digest || r.Bytes < 1 {
			t.Fatal(r)
		}
		if round == "initial" {
			first = r.Bytes
		} else if r.Bytes >= first {
			t.Fatal("unchanged blocks sent again")
		}
		if layer(dst, "cmotion-receive"+suffix, round, bytes.NewReader(raw), io.Discard) == nil {
			t.Fatal("replay overwrote layer")
		}
	}
	if err := os.Symlink("pages-1.img", filepath.Join(src, "initial", "alias.img")); err != nil {
		t.Fatal(err)
	}
	if layer(src, "cmotion-send"+suffix, "initial", nil, io.Discard) == nil {
		t.Fatal("checkpoint symlink accepted")
	}
}

func TestStoppedCredentials(t *testing.T) {
	s, err := parseSpec([]byte(bundle(srcUID)), cid)
	if err != nil {
		t.Fatal(err)
	}
	status := "State:\tT (stopped)\nNSpid:\t555\t1\nPPid:\t123\nUid:\t999 999 999 999\nGid:\t999 999 999 999\nNoNewPrivs:\t1\n"
	for _, k := range []string{"CapEff", "CapInh", "CapPrm", "CapAmb", "CapBnd"} {
		status += k + ":\t0000000000000000\n"
	}
	if err := s.checkStatus(status, 123); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{
		{"555\t1", "555\t2"}, {"123", "44"}, {"Uid:\t999", "Uid:\t0"}, {"Gid:\t999", "Gid:\t0"},
		{"CapInh:\t0", "CapInh:\t1"}, {"CapEff:\t0", "CapEff:\t1"}, {"CapBnd:\t0", "CapBnd:\t1"},
		{"T (stopped)", "R (running)"}, {"NoNewPrivs:\t1", "NoNewPrivs:\t0"},
	} {
		if s.checkStatus(strings.Replace(status, pair[0], pair[1], 1), 123) == nil {
			t.Fatal(pair)
		}
	}
}

func TestUnsupportedMountsAndUsers(t *testing.T) {
	for _, change := range [][2]string{
		{"\"gid\":999", "\"gid\":0"}, {"\"uid\":999", "\"uid\":1e3"},
		{"/disk/mount", "/disk/extra/mount"}, {"\"bind\"", "\"tmpfs\""},
		{"\"bind\"", "\"nfs\""}, {"\"mounts\":[", "\"mounts\":[{\"destination\":\"/data\"},"},
	} {
		if _, err := contract(strings.Replace(bundle(srcUID), change[0], change[1], 1)); err == nil {
			t.Fatal(change)
		}
	}
}

func TestLocalVolumeTicket(t *testing.T) {
	makeLocal := func(uid, node string) string {
		return strings.Replace(bundle(uid), "kubernetes.io~csi/disk/mount", "kubernetes.io~local-volume/cmotion-worker-"+node, 1)
	}
	src, err := contract(makeLocal(srcUID, "a"))
	if err != nil {
		t.Fatal(err)
	}
	dest, err := contract(makeLocal(dstUID, "b"))
	if err != nil {
		t.Fatal(err)
	}
	src.UID = dstUID
	ticket := ticket{SourceUID: srcUID, Target: src}
	if ticket.validate(dest) == nil {
		t.Fatal("local PV switch missing approval")
	}
	ticket.Target.LocalPV = "cmotion-worker-b"
	if err = ticket.validate(dest); err != nil {
		t.Fatal(err)
	}
	if _, err = contract(makeLocal(dstUID, "c")); err == nil {
		t.Fatal("unknown local PV")
	}
}

func TestRunningDigestForTaggedSource(t *testing.T) {
	pinned := "example.com/lib/server@sha256:" + strings.Repeat("b", 64)
	raw := strings.Replace(bundle(srcUID), pinned, "example.com/lib/server:1.0", 1)
	src, err := parseSpec([]byte(raw), cid)
	if err != nil {
		t.Fatal(err)
	}
	got, err := src.sourceProfile(cid, pinned)
	want, e := contract(bundle(srcUID))
	if err != nil || e != nil || got != want {
		t.Fatal(got, want, err, e)
	}
	if _, err = src.fingerprint(cid); err == nil {
		t.Fatal("accepted a tag on the destination")
	}
	for _, bad := range []string{"example.com/lib/server:1.0", "another/" + pinned, "sha256:" + cid} {
		if _, err = src.sourceProfile(cid, bad); err == nil {
			t.Fatal("accepted unrelated image", bad)
		}
	}
}

func TestLocalPreDumpRequiresQualifiedAOF(t *testing.T) {
	tk := ticket{DirtyPages: true, SourceUID: srcUID, Target: profile{UID: dstUID, SystemdCgroup: true, LocalPV: "cmotion-worker-b", Container: "redis", Image: redisImage}}
	if err := tk.validate(tk.Target); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*profile){
		func(p *profile) { p.Container = "memcached" },
		func(p *profile) { p.Image = "different" },
		func(p *profile) { p.LocalPV = "foreign-volume" },
		func(p *profile) { p.SystemdCgroup = false },
		func(p *profile) { p.CSI = true },
	} {
		bad := tk
		change(&bad.Target)
		if bad.validate(bad.Target) == nil {
			t.Fatal("unsafe live disk ticket")
		}
	}
}

func TestRetainedCatalogVolumeCannotSwitchNames(t *testing.T) {
	catalog := func(uid, pv string) string {
		raw := strings.Replace(bundle(uid), "kubernetes.io~csi/disk/mount", "kubernetes.io~local-volume/"+pv, 1)
		return strings.Replace(raw, `"io.kubernetes.cri.container-name":"server"`, `"io.kubernetes.cri.container-name":"catalog"`, 1)
	}
	src, err := contract(catalog(srcUID, "cmotion-catalog"))
	if err != nil || src.LocalPV != "cmotion-catalog" || src.CSI {
		t.Fatal(src, err)
	}
	dest, err := contract(catalog(dstUID, "cmotion-catalog"))
	if err != nil || src.Digest != dest.Digest {
		t.Fatal("same binding rejected", err)
	}
	other, err := contract(catalog(dstUID, "cmotion-worker-b"))
	if err != nil || src.Digest == other.Digest {
		t.Fatal("retained PV alias", err)
	}
	src.UID, src.LocalPV = dstUID, other.LocalPV
	if (ticket{SourceUID: srcUID, Target: src}).validate(other) == nil {
		t.Fatal("retargeted a same-claim restore")
	}
	if _, err := contract(strings.Replace(bundle(srcUID), "kubernetes.io~csi/disk/mount", "kubernetes.io~local-volume/cmotion-catalog", 1)); err == nil {
		t.Fatal("non-catalog retained PV accepted")
	}
}

func TestOptInParallelTicket(t *testing.T) {
	p := profile{UID: dstUID, SystemdCgroup: true, Container: "redis", Image: redisImage, QoS: "Burstable"}
	base := ticket{Target: p, SourceUID: srcUID, DirectCRI: true, Transfer: cid, PageBlocks: true, DirtyPages: true}
	if err := base.validate(p); err != nil {
		t.Fatal(err)
	}
	base.EagerCopy = true
	if base.validate(p) == nil {
		t.Fatal("accepted eager mode with ordinary CRIU")
	}
	base.ParallelCRIU = strings.Repeat("f", 64)
	if (base.validate(p) == nil) != parallelSupported {
		t.Fatal("wrong platform decision for eager mode")
	}
	base.Preload = &preloadRequest{Parent: cid, Stdout: "pipe:[10]", Stderr: "pipe:[11]"}
	if base.validate(p) == nil {
		t.Fatal("accepted conflicting preload and eager copy")
	}
	base.EagerCopy = false
	if (base.validate(p) == nil) != parallelSupported {
		t.Fatal("wrong platform decision for preload")
	}
	for _, req := range []preloadRequest{
		{Parent: "invalid", Stdout: "pipe:[10]", Stderr: "pipe:[11]"},
		{Parent: cid, Stdout: "/dev/null", Stderr: "pipe:[11]"},
		{Parent: cid, Stdout: "pipe:[10]", Stderr: "pipe:[10]"},
		{Parent: cid, Stdout: "pipe:[10]", Stderr: "pipe:[" + strings.Repeat("9", 64) + "]"},
	} {
		base.Preload = &req
		if base.validate(p) == nil || req.valid() {
			t.Fatal("unqualified preload", req)
		}
	}
	base.Preload = nil
	if (base.validate(p) == nil) != parallelSupported {
		t.Fatal("wrong platform decision")
	}
	for i, mutate := range []func(*ticket){
		func(a *ticket) { a.PageBlocks = false },
		func(a *ticket) { a.DirectCRI = false },
		func(a *ticket) { a.DirtyPages = false },
		func(a *ticket) { a.ParallelCRIU = "criu" },
		func(a *ticket) { a.Target.Container = "memcached" },
		func(a *ticket) { a.Target.LocalPV = "cmotion-worker-b" },
		func(a *ticket) { a.Target.Image = "other" },
		func(a *ticket) { a.Target.SystemdCgroup = false },
	} {
		a := base
		mutate(&a)
		if a.validate(a.Target) == nil {
			t.Fatalf("accepted parallel ticket variant %d", i)
		}
	}
}
