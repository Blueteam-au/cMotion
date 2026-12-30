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
	if err := compareExecution(&out, first, next, now); err != nil ||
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
		if compareExecution(&out, first, b, now) == nil || out.Len() != 0 {
			t.Fatal("accepted invalid observation", i)
		}
	}
	out.Reset()
	cold := sampleLayout(t, next, now, strings.Repeat("a", 64))
	if err := compareExecution(&out, first, cold, now); err == nil || err.Error() != "process layout differs from the selected source" || out.Len() != 0 {
		t.Fatal("cold process matched", err)
	}
}
