package mountstate

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const (
	uid     = "11111111-1111-1111-1111-111111111111"
	bootID  = "22222222-2222-2222-2222-222222222222"
	pod     = "33333333-3333-3333-3333-333333333333"
	peer    = "44444444-4444-4444-4444-444444444444"
	global  = "/var/lib/kubelet/plugins/kubernetes.io/csi/"
	vols    = "/var/lib/kubelet/pods/" + pod + "/volumes/"
	publish = vols + "kubernetes.io~csi/private-pv/mount"
)

func line(path string) string {
	return "107 108 0:32 / " + path + " rw,nosuid,nodev shared:222 - nfs4 private-server:/private-path rw,vers=4.1,addr=private-ip\n"
}

func TestScanMountInfo(t *testing.T) {
	stage := global + "nfs.csi.k8s.io/" + digest("private-handle") + "/globalmount"
	in := line("/") + line("/etc/hosts") + line("/unrelated\\040directory") +
		"50 24 0:4 net:[40777] /run/netns/cni-work rw shared:19 - nsfs nsfs rw\n" +
		line(vols+"kubernetes.io~secret/token") + line(vols+"kubernetes.io~projected/kube-api-access") +
		line(vols+"kubernetes.io~empty-dir/cache") + line(publish) + line(stage) + line(publish) +
		strings.Replace(line(vols+"kubernetes.io~local-volume/disk"), "rw,vers", "ro,vers", 1) +
		strings.Replace(line(vols+"kubernetes.io~nfs/shared"), "rw,nosuid", "ro,nosuid", 1)
	mounts, err := Scan(strings.NewReader(in))
	if err != nil || len(mounts) != 5 {
		t.Fatal(err, mounts)
	}
	expected := map[Entry]int{
		Publication(CSI, pod, "private-pv", true):       2,
		Publication(Local, pod, "disk", false):          1,
		Publication(NFS, pod, "shared", false):          1,
		Stage("nfs.csi.k8s.io", "private-handle", true): 1,
	}
	for _, e := range mounts {
		expected[e]--
	}
	for _, count := range expected {
		if count != 0 {
			t.Fatal(expected)
		}
	}
	raw, _ := json.Marshal(mounts)
	for _, secret := range []string{"private", "nfs.csi", "/var/", pod, "shared", "disk", "globalmount", digest("private-handle")} {
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatal("mount details leaked")
		}
	}
}

func TestUnsupportedPathsNeverLookEmpty(t *testing.T) {
	for _, path := range []string{
		global + "old/globalmount", global + "driver/not-digest/globalmount", global + "volumeDevices/publish/disk/uid",
		"/var/lib/kubelet/plugins/kubernetes.io/aws-ebs/mounts/device",
		"/var/lib/kubelet/pods/" + pod + "/volumeDevices/kubernetes.io~csi/disk",
		"/var/lib/kubelet/pods/" + pod + "/volume-subpaths/disk/ctr/0",
		vols + "unqualified/volume", publish + "/child", publish + "\\040(deleted)",
		"/alternate/pods/" + pod + "/volumes/kubernetes.io~csi/disk/mount",
		vols + "kubernetes.io~csi/disk", vols + "kubernetes.io~csi/disk/other",
	} {
		got, err := Scan(strings.NewReader(line(path)))
		if err != nil || len(got) != 1 || got[0].Kind != Unknown {
			t.Fatal(path, got, err)
		}
	}
}

func TestIncompleteMountInfo(t *testing.T) {
	for _, raw := range []string{"", "\n", "garbage\n", line("/") + "private-raw-line\n",
		strings.TrimSuffix(line(publish), "\n"), strings.Replace(line(publish), "rw,nosuid", "noexec,nosuid", 1),
		strings.Replace(line(publish), "107", "wrong", 1), strings.Replace(line(publish), "108", "-1", 1),
		strings.Replace(line(publish), "0:32", "32", 1), strings.Replace(line(publish), "0:32", "0:bad", 1),
		strings.Replace(line(publish), " / ", " relative ", 1), line("/unrelated/.." + publish),
		strings.Replace(line(publish), " - ", " ", 1), strings.Replace(line(publish), "rw,vers", "ro,rw,vers", 1),
		strings.Repeat("x", 2<<20) + "\n"} {
		if rows, err := Scan(strings.NewReader(raw)); err == nil || rows != nil || strings.Contains(err.Error(), "private") {
			t.Fatal("incomplete input was not safely rejected")
		}
	}
}

func TestReceiptIntegrity(t *testing.T) {
	now := time.Unix(1800000000, 0)
	entries, err := Scan(strings.NewReader(line("/") + line(publish)))
	if err != nil {
		t.Fatal(err)
	}
	r, err := New("worker-a", uid, bootID, "mnt:[4026531840]", entries, now)
	if err != nil || !r.Matches("worker-a", uid, bootID, now) {
		t.Fatal(err)
	}
	if r.Matches("worker-b", uid, bootID, now) || r.Matches("worker-a", uid, peer, now) ||
		r.Matches("worker-a", peer, bootID, now) || r.Matches("worker-a", uid, bootID, now.Add(3*time.Minute)) ||
		r.Matches("worker-a", uid, bootID, now.Add(-time.Minute)) {
		t.Fatal("stale or unrelated worker")
	}
	raw, _ := json.Marshal(r)
	if bytes.Contains(raw, []byte(bootID)) || bytes.Contains(raw, []byte("4026531840")) {
		t.Fatal("raw kernel identities exposed")
	}
	empty, err := New("worker-b", peer, bootID, "mnt:[4026531841]", []Entry{}, now)
	if err != nil {
		t.Fatal(err)
	}
	more, _ := json.Marshal(empty)
	if rows, err := Read(strings.NewReader(string(raw) + "\n" + string(more) + "\n")); err != nil || len(rows) != 2 {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "null", string(raw) + "!", string(raw) + string(raw),
		strings.Replace(string(raw), "worker-a", "worker-b", 1),
		strings.Replace(string(raw), "{", `{"node":"worker-a",`, 1),
		strings.Replace(string(more), `"entries":[]`, `"entries":null`, 1),
		strings.Replace(string(more), `"entries":[],`, "", 1),
		strings.Replace(string(more), `"entries"`, `"Entries"`, 1),
		strings.Replace(string(more), "{", `{"extra":"private-field",`, 1),
	} {
		if rows, err := Read(strings.NewReader(bad)); err == nil || rows != nil || strings.Contains(err.Error(), "private") {
			t.Fatal("incomplete evidence accepted")
		}
	}
}
