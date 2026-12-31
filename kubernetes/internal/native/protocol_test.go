package native

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestLayerReuseAndTamper(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, b []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("inventory.img", []byte("metadata"))
	write("pstree.img", []byte("process"))
	pages := bytes.Repeat([]byte{0x42}, BlockSize*2+1)
	write("pages-1.img", pages)
	im, source, n, err := Capture(dir, nil)
	if err != nil || n != BlockSize+1+15 {
		t.Fatal(n, err)
	}
	cache, err := im.Install(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	pages[len(pages)-1]++
	write("pages-1.img", pages)
	im, _, n, err = Capture(dir, source)
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	var wire bytes.Buffer
	if err = Send(&wire, Message{Image: im}); err != nil {
		t.Fatal(err)
	}
	r, err := Receive(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Image.Install(t.TempDir(), nil); err == nil {
		t.Fatal("missing parent accepted")
	}
	dst := t.TempDir()
	if _, err = r.Image.Install(dst, cache); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dst, "pages-1.img"))
	if err != nil || !bytes.Equal(got, pages) {
		t.Fatal("bad reconstruction", err)
	}
	for _, part := range r.Image.Blocks {
		part[0]++
	}
	if _, err = r.Image.Install(t.TempDir(), cache); err == nil {
		t.Fatal("tampered block accepted")
	}
	for _, name := range []string{"../escape.img", "/tmp/escape.img", "inventory.img", "parent", "a/b.img"} {
		bad := *im
		bad.Files = append(bad.Files, File{Name: name, Digest: Hash(nil)})
		if _, err = bad.Install(t.TempDir(), cache); err == nil {
			t.Fatalf("accepted %q", name)
		}
	}
}
func TestBoundedFrame(t *testing.T) {
	var b bytes.Buffer
	for _, n := range []uint32{maxFrame + 1, 1024, 0} {
		b.Reset()
		binary.Write(&b, binary.BigEndian, n)
		if _, err := Receive(&b); err == nil {
			t.Fatal("accepted oversized or incomplete frame")
		}
	}
}
func TestWitness(t *testing.T) {
	w := Witness{ID: Nonce(), Digest: Hash(nil), FD: 3, Count: 2, Offset: 2}
	if !w.Valid() {
		t.Fatal("valid witness rejected")
	}
	w.Persistent = true
	if w.Valid() {
		t.Fatal("wrong PVC offset accepted")
	}
	w.Offset = 130
	if !w.Valid() {
		t.Fatal("valid ledger rejected")
	}
	w.ID = ""
	if w.Valid() {
		t.Fatal("missing identity accepted")
	}
}
func TestPodAdmission(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		b, _ := json.Marshal(template("ledger", "worker-a", "seed", persistent))
		var p pod
		if err := json.Unmarshal(b, &p); err != nil {
			t.Fatal(err)
		}
		p.Spec.NodeName = "worker-a"
		p.Metadata.UID = "test"
		if err := p.validate(false); err != nil {
			t.Fatal(err)
		}
		for _, change := range []func(*pod){
			func(p *pod) { p.Spec.HostPID = true }, func(p *pod) { p.Spec.HostNetwork = true },
			func(p *pod) { p.Spec.InitContainers = []any{1} }, func(p *pod) { p.Metadata.OwnerReferences = []any{1} },
			func(p *pod) { p.Spec.RestartPolicy = "Always" }, func(p *pod) { p.Spec.Containers = append(p.Spec.Containers, p.Spec.Containers[0]) },
			func(p *pod) { p.Spec.Volumes = append(p.Spec.Volumes, volume{Name: "unexpected"}) },
			func(p *pod) { p.Metadata.DeletionTimestamp = "now" }, func(p *pod) { p.Spec.AutomountServiceAccountToken = nil },
		} {
			bad := p
			change(&bad)
			if bad.validate(false) == nil {
				t.Fatal("unsupported Pod accepted")
			}
		}
	}
}
func TestStorageAdmission(t *testing.T) {
	var v claim
	var p pv
	if err := json.Unmarshal([]byte(`{"metadata":{"name":"cmotion-worker-a","uid":"c"},"spec":{"volumeName":"cmotion-worker-a","volumeMode":"Filesystem","accessModes":["ReadWriteOnce"]},"status":{"phase":"Bound"}}`), &v); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"metadata":{"name":"cmotion-worker-a","uid":"p"},"spec":{"volumeMode":"Filesystem","accessModes":["ReadWriteOnce"],"persistentVolumeReclaimPolicy":"Retain","claimRef":{"name":"cmotion-worker-a","uid":"c","namespace":"cmotion-lab"},"local":{"path":"/var/lib/cmotion-lab/worker-a"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"kubernetes.io/hostname","operator":"In","values":["worker-a"]}]}]}}},"status":{"phase":"Bound"}}`), &p); err != nil {
		t.Fatal(err)
	}
	if _, err := validateBinding("worker-a", v, p); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*pv){
		func(p *pv) { p.Spec.ClaimRef.UID = "other" }, func(p *pv) { p.Spec.Local.Path = "/" },
		func(p *pv) { p.Spec.AccessModes = []string{"ReadWriteMany"} }, func(p *pv) { p.Spec.NodeAffinity.Required.NodeSelectorTerms = nil },
		func(p *pv) { p.Spec.StorageClassName = "other" }, func(p *pv) { p.Status.Phase = "Released" },
	} {
		bad := p
		change(&bad)
		if _, err := validateBinding("worker-a", v, bad); err == nil {
			t.Fatal("unsafe binding accepted")
		}
	}
}

func TestStandbyFailureFence(t *testing.T) {
	var p pod
	if err := json.Unmarshal([]byte(`{"metadata":{"uid":"uid"},"spec":{"nodeName":"b","restartPolicy":"Never"},"status":{"phase":"Failed","containerStatuses":[{"state":{"terminated":{"reason":"Error","exitCode":137,"containerID":"containerd://test","finishedAt":"2026-12-29T22:41:42Z"}}}]}}`), &p); err != nil {
		t.Fatal(err)
	}
	r := Ref{UID: "uid", Node: "b", Container: "containerd://test"}
	j := journal{Target: r, Phase: "Copying"}
	if !j.failedStandby(p, r) {
		t.Fatal("standby death not recognized")
	}
	for _, phase := range []string{"Holding", "Restoring", "Commit", "Activated", ""} {
		j.Phase = phase
		if j.failedStandby(p, r) {
			t.Fatal("unsafe recovery", phase)
		}
	}
	j.Phase = "Copying"
	p.Status.ContainerStatuses[0].State.Terminated.Reason = "ContainerStatusUnknown"
	if j.failedStandby(p, r) {
		t.Fatal("unknown outcome accepted")
	}
}

func TestCompressedFrame(t *testing.T) {
	var b bytes.Buffer
	data := bytes.Repeat([]byte("abcdef"), 50000)
	if err := Send(&b, Message{Database: data}); err != nil {
		t.Fatal(err)
	}
	frame := b.Bytes()
	if frame[0]&128 == 0 || len(frame) >= len(data) {
		t.Fatal("expected compressed frame")
	}
	m, err := Receive(bytes.NewReader(frame))
	if err != nil || !bytes.Equal(m.Database, data) {
		t.Fatal(err)
	}
	frame = append(frame, 0)
	binary.BigEndian.PutUint32(frame, 1<<31|uint32(len(frame)-4))
	if _, err = Receive(bytes.NewReader(frame)); err == nil {
		t.Fatal("trailing compressed bytes accepted")
	}
}

func TestStableService(t *testing.T) {
	var s service
	var e endpoints
	if err := json.Unmarshal([]byte(`{"metadata":{"name":"motion","uid":"svc"},"spec":{"type":"ClusterIP","clusterIP":"10.43.0.23","ports":[{"port":8080,"targetPort":8080,"protocol":"TCP"}],"selector":{"app":"motion-gateway"}}}`), &s); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"items":[{"addressType":"IPv4","endpoints":[{"addresses":["10.42.0.4"],"conditions":{"ready":true},"targetRef":{"uid":"u","namespace":"cmotion-lab","kind":"Pod","name":"motion-gateway"}}]}]}`), &e); err != nil {
		t.Fatal(err)
	}
	gate := Ref{Name: "motion-gateway", IP: "10.42.0.4", UID: "u"}
	if got, err := routeIdentity(s, e, gate); err != nil || got.UID != "svc" {
		t.Fatal(got, err)
	}
	if _, err := routeIdentity(s, e, Ref{Name: gate.Name, IP: gate.IP, UID: "v"}); err == nil {
		t.Fatal("stale UID accepted")
	}
	e.Items = append(e.Items, e.Items[0])
	if _, err := routeIdentity(s, e, gate); err == nil {
		t.Fatal("extra endpoint accepted")
	}
	e.Items = e.Items[:1]
	e.Items[0].Endpoints[0].Conditions.Ready = nil
	if _, err := routeIdentity(s, e, gate); err == nil {
		t.Fatal("absent readiness accepted")
	}
}

func TestReusePagesAcrossAShift(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(src, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("inventory.img", []byte("inventory"))
	write("pstree.img", []byte("process"))
	page := func(b byte) []byte { return bytes.Repeat([]byte{b}, 4096) }
	write("pages-1.img", bytes.Join([][]byte{page(1), page(2), page(3), page(4)}, nil))
	index, err := Index(src, true)
	if err != nil {
		t.Fatal(err)
	}
	moved := bytes.Join([][]byte{page(2), page(3), page(4), page(5)}, nil)
	write("pages-1.img", moved)
	im, _, sent, err := CapturePages(src, index)
	if err != nil || sent != 4096 {
		t.Fatal(sent, err)
	}
	if _, err := im.Install(dst, index); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(dst, "pages-1.img")); err != nil || !bytes.Equal(got, moved) {
		t.Fatal("changed page order", err)
	}
	index[Hash(page(3))][0] ^= 1
	if _, err := im.Install(t.TempDir(), index); err == nil {
		t.Fatal("corrupt reused page accepted")
	}
}

func TestLargeFileAndBlockChecksAreIndependent(t *testing.T) {
	src := t.TempDir()
	data := make([]byte, (1<<20)+4096)
	for off := 0; off < len(data); off += 4096 {
		binary.BigEndian.PutUint32(data[off:], uint32(off))
	}
	for name, raw := range map[string][]byte{"pages-1.img": data, "inventory.img": {1}, "pstree.img": {2}, "empty.img": nil} {
		if err := os.WriteFile(filepath.Join(src, name), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	parent := map[string][]byte{Hash(data[:4096]): bytes.Clone(data[:4096])}
	im, _, _, err := CapturePages(src, parent)
	if err != nil {
		t.Fatal(err)
	}
	pages := &im.Files[2]
	if pages.Name != "pages-1.img" || pages.Digest != Hash(data) || len(pages.Parts) != len(data)/4096 || im.Files[0].Parts != nil {
		t.Fatal("capture changed file order, digest or empty file encoding")
	}
	for i, key := range pages.Parts {
		if key != Hash(data[i*4096:(i+1)*4096]) {
			t.Fatal("out-of-order block", i)
		}
	}
	dir := t.TempDir()
	if _, err := im.Install(dir, parent); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, pages.Name)); err != nil || !bytes.Equal(data, got) {
		t.Fatal("readback changed page order", err)
	}
	reject := func() {
		t.Helper()
		dir := t.TempDir()
		if _, err := im.Install(dir, parent); err == nil {
			t.Fatal("accepted inconsistent image")
		}
		if _, err := os.Stat(filepath.Join(dir, pages.Name)); !os.IsNotExist(err) {
			t.Fatal("published unverified contents", err)
		}
	}
	// Every reference must be checked even if the whole-file digest matches.
	for i, table := range []map[string][]byte{parent, im.Blocks} {
		key := pages.Parts[i]
		table[key][0] ^= 1
		data[i*4096] ^= 1
		pages.Digest = Hash(data)
		reject()
		table[key][0] ^= 1
		data[i*4096] ^= 1
	}
	// Every block now matches its key. The ordered file digest is stale.
	reject()
}

func TestReadbackRequiresExactLengthAndHash(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pages-1.img")
	want := []byte("frozen")
	digest := Hash(want)
	if verifyFile(path, bytes.Clone(want), digest) {
		t.Fatal("accepted missing file")
	}
	for _, data := range []string{"frozen", "froze", "frozen!", "FROZEN", ""} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		// A stale suffix from the original buffer must not complete a short read.
		if verifyFile(path, bytes.Clone(want), digest) != (data == string(want)) {
			t.Fatal("unexpected verification for", data)
		}
		if verifyFile(path, nil, Hash(nil)) != (data == "") {
			t.Fatal("incorrect empty file check")
		}
	}
}

func TestLargerFirstPreDumpOnly(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"inventory.img", "pagemap-1.img", "pages-1.img"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte{1}, 0600); err != nil {
			t.Fatal(err)
		}
	}
	pages := filepath.Join(dir, "pages-1.img")
	if err := os.Truncate(pages, MaxImage); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := CapturePages(dir, nil); err == nil {
		t.Fatal("unqualified image limit changed")
	}
	im, _, _, err := CaptureInitialPages(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = im.InstallPreDump(t.TempDir(), nil); err == nil {
		t.Fatal("oversize delta")
	}
	if _, err = im.InstallInitialPages(t.TempDir(), map[string][]byte{}); err == nil {
		t.Fatal("initial parent")
	}
	dst := t.TempDir()
	if _, err = im.InstallInitialPages(dst, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = IndexInitialPages(dst); err != nil {
		t.Fatal(err)
	}
	if _, err = Index(dst, true); err == nil {
		t.Fatal("unexpected larger parent accepted")
	}
	if err = os.Truncate(pages, MaxInitialPages); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = CaptureInitialPages(dir, nil); err == nil {
		t.Fatal("missing cumulative pre-dump limit")
	}
	if err = os.Truncate(pages, 4096); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "pstree.img"), []byte{1}, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = CaptureInitialPages(dir, nil); err == nil {
		t.Fatal("restorable image in initial memory profile")
	}
}
