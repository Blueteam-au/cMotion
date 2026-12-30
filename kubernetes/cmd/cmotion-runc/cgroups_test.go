package main

import (
	"strings"
	"testing"
)

func TestSystemdLeaves(t *testing.T) {
	profiles := map[string]bool{}
	for _, test := range []struct{ class, dir, prefix string }{
		{"Guaranteed", "/kubepods.slice/", "kubepods-pod"},
		{"Burstable", "/kubepods.slice/kubepods-burstable.slice/", "kubepods-burstable-pod"},
		{"BestEffort", "/kubepods.slice/kubepods-besteffort.slice/", "kubepods-besteffort-pod"},
	} {
		slice := func(uid string) string { return test.prefix + strings.ReplaceAll(uid, "-", "_") + ".slice" }
		oci := func(uid string) string { return slice(uid) + ":cri-containerd:" + cid }
		rewrite := func(uid, value string) string {
			return strings.Replace(bundle(uid), "/kubepods/burstable/pod"+uid+"/"+cid, value, 1)
		}
		source := rewrite(srcUID, oci(srcUID))
		s, err := parseSpec([]byte(source), cid)
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := s.cgroup(cid)
		if err != nil || leaf.kernel != test.dir+slice(srcUID)+"/cri-containerd-"+cid+".scope" ||
			!leaf.systemd || leaf.qos != test.class {
			t.Fatal(leaf, err)
		}
		p, err := contract(source)
		if err != nil || !p.SystemdCgroup || p.QoS != test.class || profiles[p.Digest] {
			t.Fatal("wrong profile", p, err)
		}
		profiles[p.Digest] = true
		target, err := contract(rewrite(dstUID, oci(dstUID)))
		p.UID = dstUID
		if err != nil || p != target {
			t.Fatal("different profiles after remapping", err)
		}
		normal, err := contract(bundle(dstUID))
		if err != nil || normal.Digest == p.Digest || (ticket{Target: p, SourceUID: srcUID}).validate(normal) == nil {
			t.Fatal("unexpected cgroup driver accepted")
		}
		for _, malformed := range []string{oci(dstUID), test.prefix + srcUID + ".slice:cri-containerd:" + cid,
			oci(srcUID) + ".scope", leaf.kernel, strings.Replace(oci(srcUID), ":cri-containerd:", ":runc:", 1),
			strings.Replace(oci(srcUID), cid, strings.Repeat("b", 64), 1), "/" + oci(srcUID)} {
			if _, err := contract(rewrite(srcUID, malformed)); err == nil {
				t.Fatal("foreign systemd leaf", malformed)
			}
		}
	}
}

func TestShimCgroupFlag(t *testing.T) {
	global := []string{"--root", root, "--log", "/run/test", "--log-format", "json"}
	for _, args := range [][]string{{"start", cid}, {"--systemd-cgroup", "start", cid}} {
		full := append(global, args...)
		offset, err := shimOperation(full)
		if err != nil || offset != len(full)-2 || full[offset] != "start" {
			t.Fatal("wrong operation", offset, err)
		}
	}
	for _, invalid := range [][]string{{"start"}, {"--systemd-cgroup", "start"}, {"--systemd-cgroup", "--systemd-cgroup", "start", cid},
		{"--systemd-cgroup=true", "create", cid}, {"--root", "/other", "create", cid}} {
		if _, err := shimOperation(append(global, invalid...)); err == nil {
			t.Fatal("accepted unsupported flag", invalid)
		}
	}
}
