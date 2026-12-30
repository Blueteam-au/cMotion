package plan

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

func sourceReceipt() cristatus.Receipt {
	return cristatus.Receipt{Identity: cristatus.Identity{
		UID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", ID: strings.Repeat("b", 64), Namespace: "app", Name: "db-0", Container: "db",
		Image: "db@sha256:" + strings.Repeat("a", 64), PID: 202, Sandbox: strings.Repeat("c", 64), IP: "1.2.3.4",
		RuntimeType: "io.containerd.runc.v2", RuntimeVersion: "v2.1.4", StartedAt: 1798588665123456789}}
}

func reportedTask(t *testing.T, sidecar bool) (cluster, Options) {
	t.Helper()
	c := base()
	c["nodes b"] = strings.Replace(c["nodes b"], `"status":{`, `"status":{"allocatable":{"cpu":"4","memory":"4Gi","pods":"32"},`, 1)
	a := sourceReceipt()
	var l struct{ Items []pod }
	if err := json.Unmarshal([]byte(c["pods"]), &l); err != nil {
		t.Fatal(err)
	}
	p := &l.Items[0]
	p.Metadata.UID = a.UID
	st := &p.Status.ContainerStatuses[0]
	st.ContainerID, st.ImageID = "containerd://"+a.ID, a.Image
	st.State.Running.StartedAt = time.Unix(0, a.StartedAt).UTC().Format(time.RFC3339)
	o := Options{Resource: "pod/db-0", Namespace: "app", To: "b", CRI: []cristatus.Receipt{a}}
	if sidecar {
		b := a
		b.Container, b.ID, b.PID = "helper", strings.Repeat("d", 64), 203
		init := p.Spec.Containers[0]
		init.Name, init.RestartPolicy = b.Container, "Always"
		p.Spec.InitContainers = []container{init}
		h := *st
		h.Name, h.ContainerID = b.Container, "containerd://"+b.ID
		p.Status.InitContainerStatuses = []containerStatus{h}
		o.CRI = append(o.CRI, b)
	}
	raw, err := json.Marshal(l)
	if err != nil {
		t.Fatal(err)
	}
	c["pods"] = string(raw)
	return c, o
}

func TestSuppliedRuntimeEvidence(t *testing.T) {
	c, o := reportedTask(t, false)
	r, err := Inspect(t.Context(), c, o)
	if err != nil || r.Executable || len(r.Blockers) != 0 || r.Pods[0].Containers[0].CRI != "match" {
		t.Fatal(r, err)
	}
	data, _ := json.Marshal(r)
	for _, private := range []string{o.CRI[0].ID, o.CRI[0].Sandbox, "1798588665", "runtimeType", "cpuNs", "memoryBytes", "pid"} {
		if strings.Contains(string(data), private) {
			t.Fatal("receipt details in report", private)
		}
	}
	for _, edit := range []func(*cristatus.Receipt){
		func(a *cristatus.Receipt) { a.Name = "reused" },
		func(a *cristatus.Receipt) { a.Namespace = "other" },
		func(a *cristatus.Receipt) { a.RuntimeVersion = "v2.1.5" },
		func(a *cristatus.Receipt) { a.ID = strings.Repeat("e", 64) },
		func(a *cristatus.Receipt) { a.StartedAt += int64(time.Second) },
		func(a *cristatus.Receipt) { a.IP = "10.2.3.5" },
		func(a *cristatus.Receipt) { a.Image = "new@sha256:" + a.ID },
		func(a *cristatus.Receipt) { a.Handler = "cmotion" },
		func(a *cristatus.Receipt) { a.Attempt++ },
		func(a *cristatus.Receipt) { a.SandboxAttempt++ },
	} {
		a := sourceReceipt()
		edit(&a)
		o.CRI = []cristatus.Receipt{a}
		r, err := Inspect(t.Context(), c, o)
		if err != nil || r.Executable || len(r.Pods[0].Blockers) == 0 || r.Pods[0].Containers[0].CRI != "conflict" {
			t.Fatal(r, err)
		}
	}
	old := sourceReceipt()
	old.UID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	for _, data := range [][]cristatus.Receipt{{old}, {sourceReceipt(), sourceReceipt()}, {}, {cristatus.Receipt{}}} {
		o.CRI = data
		if _, err := Inspect(t.Context(), c, o); err == nil {
			t.Fatal("unrelated, missing or duplicate observation accepted")
		}
	}
}

func TestEvidenceRuntimeClass(t *testing.T) {
	c, o := reportedTask(t, false)
	c["pods"] = strings.Replace(c["pods"], `"RuntimeClassName":""`, `"RuntimeClassName":"custom"`, 1)
	o.CRI[0].Handler = "cmotion"
	if _, err := Inspect(t.Context(), c, o); !errors.Is(err, errForbidden) {
		t.Fatal("missing class read", err)
	}
	c["runtimeclasses.node.k8s.io custom"] = `{"metadata":{"name":"custom","uid":"class"},"handler":"cmotion"}`
	r, err := Inspect(t.Context(), c, o)
	if err != nil || r.Pods[0].Containers[0].CRI != "match" || len(r.Blockers) == 0 {
		t.Fatal(r, err)
	}
	o.CRI[0].Handler = "custom"
	r, err = Inspect(t.Context(), c, o)
	if err != nil || r.Pods[0].Containers[0].CRI != "conflict" {
		t.Fatal("assumed class name was handler", err)
	}
}

func TestSuppliedSidecarEvidence(t *testing.T) {
	c, o := reportedTask(t, true)
	verify := func(sidecar, main string) {
		t.Helper()
		r, err := Inspect(t.Context(), c, o)
		if err != nil || r.Executable || len(r.Blockers) == 0 || r.Pods[0].Containers[0].CRI != sidecar ||
			r.Pods[0].Containers[1].CRI != main {
			t.Fatal(r, err)
		}
	}
	verify("match", "match")
	o.CRI[1].Sandbox = strings.Repeat("f", 64)
	verify("conflict", "conflict")
	o.CRI[1].Sandbox = o.CRI[0].Sandbox
	o.CRI[1].PID = o.CRI[0].PID
	verify("conflict", "conflict")
	o.CRI = o.CRI[:1]
	verify("missing", "match")
}
