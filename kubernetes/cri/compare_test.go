package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus/testfixture"
)

func sampleLayout(t *testing.T, r cristatus.Receipt, now time.Time, key string) cristatus.Receipt {
	t.Helper()
	o, err := ocistatus.Inspect([]byte(testfixture.Spec(r.Target())), r.Target(), now)
	if err != nil {
		t.Fatal(err)
	}
	r.OCI, err = o.WithExecution(r.Target(), key)
	if err != nil || !r.Valid() {
		t.Fatal("sample layout", err)
	}
	return r
}

func TestCompareLiveExecution(t *testing.T) {
	now := time.Now()
	first, err := inspectFixture(t, sample(), false)
	if err != nil {
		t.Fatal(err)
	}
	first.Handler = ""
	key := strings.Repeat("9", 64)
	first = sampleLayout(t, first, now.Add(-time.Second), key)
	next := first
	next.UID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	next.ID, next.Sandbox = strings.Repeat("c", 64), strings.Repeat("d", 64)
	next.Name, next.Handler, next.StartedAt = "new-pod", "cmotion", first.StartedAt+1e9
	next = sampleLayout(t, next, now, key)
	args := []string{"compare-execution", "--pod-uid", next.UID, "--container-id", next.ID,
		"--source-uid", first.UID, "--source-container-id", "containerd://" + first.ID}
	r, err := parse(args)
	if err != nil || !r.auditExecution || !r.auditOCI {
		t.Fatal(err)
	}
	b, _ := json.Marshal(first)
	if result, err := r.priorExecution(bytes.NewReader(b), now); err != nil || result != first {
		t.Fatal(err)
	}
	for _, bad := range [][]string{args[:5], append(args, "--source-uid", next.UID), append(args, "--source-container-id", next.ID)} {
		if _, err := parse(bad); err == nil {
			t.Fatal("unqualified source identifiers")
		}
	}
	for _, bad := range []string{"{}", string(b) + string(b), string(b) + strings.Repeat(" ", 1<<15),
		strings.Replace(string(b), first.UID, next.UID, 1)} {
		if _, err := r.priorExecution(strings.NewReader(bad), now); err == nil {
			t.Fatal("bad prior execution")
		}
	}
	if _, err := r.priorExecution(bytes.NewReader(b), now.Add(3*time.Minute)); err == nil {
		t.Fatal("expired evidence")
	}
	var out bytes.Buffer
	if err := compareExecution(&out, first, next, now, localRetarget{}); err != nil ||
		out.String() != `{"applicationContinuity":"unverified","processLayout":"match"}`+"\n" {
		t.Fatal("unexpected comparison", err)
	}
	for i, change := range []func(*cristatus.Receipt){
		func(v *cristatus.Receipt) { v.UID = first.UID },
		func(v *cristatus.Receipt) { v.ID = first.ID },
		func(v *cristatus.Receipt) { v.Sandbox = first.Sandbox },
		func(v *cristatus.Receipt) { v.StartedAt = first.StartedAt },
		func(v *cristatus.Receipt) { v.Namespace = "other" },
		func(v *cristatus.Receipt) { v.Container = "other" },
		func(v *cristatus.Receipt) { v.Image = "local.test/image@sha256:" + strings.Repeat("c", 64) },
		func(v *cristatus.Receipt) { v.Handler = "other" },
		func(v *cristatus.Receipt) { v.Attempt = 1 },
		func(v *cristatus.Receipt) { v.SandboxAttempt = 1 },
		func(v *cristatus.Receipt) { v.RuntimeVersion = "2.99.0" },
	} {
		b := next
		change(&b)
		b = sampleLayout(t, b, now, key)
		out.Reset()
		if compareExecution(&out, first, b, now, localRetarget{}) == nil || out.Len() != 0 {
			t.Fatal("accepted invalid observation", i)
		}
	}
	out.Reset()
	cold := sampleLayout(t, next, now, strings.Repeat("a", 64))
	if err := compareExecution(&out, first, cold, now, localRetarget{}); err == nil || err.Error() != "process layout differs from the selected source" || out.Len() != 0 {
		t.Fatal("cold process matched", err)
	}
}

func TestCompareRetainedLocalPV(t *testing.T) {
	now := time.Now()
	a, err := inspectFixture(t, sample(), false)
	if err != nil {
		t.Fatal(err)
	}
	a.Handler, a.Namespace = "", "motion-runtime"
	b := a
	b.UID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	b.ID, b.Sandbox = strings.Repeat("c", 64), strings.Repeat("e", 64)
	b.Name, b.Handler, b.StartedAt = "new-pod", "cmotion", a.StartedAt+1e9
	key := strings.Repeat("d", 64)
	withMount := func(r cristatus.Receipt, name, kind, dest, mode, layout string) cristatus.Receipt {
		t.Helper()
		target := r.Target()
		extra := `{"type":"bind","source":"/var/lib/kubelet/pods/` + r.UID + `/volumes/kubernetes.io~` + kind + `/` + name + `","destination":"` + dest + `","options":["` + mode + `"]},`
		raw := strings.Replace(testfixture.Spec(target), `"mounts":[`, `"mounts":[`+extra, 1)
		o, err := ocistatus.Inspect([]byte(raw), target, now)
		if err != nil {
			t.Fatal(err)
		}
		r.OCI, err = o.WithExecution(target, layout)
		if err != nil || !qualified(r, now) {
			t.Fatal("invalid observation", err)
		}
		return r
	}
	pair := localRetarget{"cmotion-worker-a", "cmotion-worker-b"}
	next := func(r cristatus.Receipt, name string) cristatus.Receipt {
		return withMount(r, name, "local-volume", "/data", "rw", key)
	}
	first, target := next(a, pair.source), next(b, pair.target)
	args := []string{"compare-execution", "--pod-uid", b.UID, "--container-id", b.ID,
		"--source-uid", a.UID, "--source-container-id", a.ID}
	for _, values := range [][]string{
		{"--source-local-pv", pair.source}, {"--target-local-pv", pair.target},
		{"--source-local-pv", pair.source, "--target-local-pv", pair.source},
		{"--source-local-pv", "", "--target-local-pv", ""},
		{"--source-local-pv", "other", "--target-local-pv", pair.target},
	} {
		if _, err := parse(append(args, values...)); err == nil {
			t.Fatal("invalid pair")
		}
	}
	r, err := parse(append(args, "--source-local-pv", pair.source, "--target-local-pv", pair.target))
	if err != nil || r.local != pair {
		t.Fatal("local arguments", err)
	}
	var out bytes.Buffer
	if err = compareExecution(&out, first, target, now, pair); err != nil || !strings.Contains(out.String(), `"targetLocalPV":"cmotion-worker-b"`) ||
		!strings.Contains(out.String(), `"sourceLocalPV":"cmotion-worker-a"`) {
		t.Fatal("expected exact local pair", err)
	}
	back := localRetarget{pair.target, pair.source}
	out.Reset()
	if err = compareExecution(&out, next(a, back.source), next(b, back.target), now, back); err != nil {
		t.Fatal(err)
	}
	for i, bad := range []cristatus.Receipt{
		next(b, pair.source), next(b, "elsewhere"),
		withMount(b, pair.target, "empty-dir", "/data", "rw", key),
		withMount(b, pair.target, "local-volume", "/wrong", "rw", key),
		withMount(b, pair.target, "local-volume", "/data", "ro", key),
		withMount(b, pair.target, "local-volume", "/data", "rw", strings.Repeat("0", 64)),
	} {
		out.Reset()
		if err = compareExecution(&out, first, bad, now, pair); err == nil || out.Len() != 0 {
			t.Fatal("unsafe mount or execution", i)
		}
	}
	for _, wrong := range []localRetarget{{}, back} {
		out.Reset()
		if err = compareExecution(&out, first, target, now, wrong); err == nil || out.Len() != 0 {
			t.Fatal("mismatched mount pair")
		}
	}
}
