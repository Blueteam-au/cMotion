package main

import (
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
)

type saved struct {
	job   nativejob.Object
	reads int
}

func (r *saved) Resource(_ context.Context, in, out any, args ...string) error {
	if in != nil || !reflect.DeepEqual(args, []string{"get", nativejob.Resource, r.job.Metadata.Name}) {
		return errors.New("unexpected API call")
	}
	r.reads++
	*out.(*nativejob.Object) = r.job
	return nil
}

func TestOnlyOriginalDecisionCanReconcile(t *testing.T) {
	const uid = "bb61cb67-b52b-48b3-b706-c8cc61b42fc"
	p := nativejob.Ref{Name: "cache", UID: uid + "1"}
	j := nativejob.Object{APIVersion: nativejob.Version, Kind: nativejob.Kind,
		Metadata: kube.Metadata{Name: "native-" + strings.Repeat("1", 32), Namespace: nativejob.Namespace, Generation: 1, UID: uid + "2", Version: "445"},
		Spec: nativejob.Spec{NamespaceUID: uid + "3", RuntimeClassUID: uid + "4", Action: "Move", Subject: nativejob.Subject{Kind: "Pod", Ref: p},
			Source: nativejob.Ref{Name: "worker-a", UID: uid + "5"}, Destination: nativejob.Ref{Name: "worker-b", UID: uid + "6"},
			Members: []nativejob.Member{{Ref: p}}}, Status: &nativejob.Status{Generation: 1, Phase: "RolledBack"}}
	if !j.Valid() {
		t.Fatal("invalid test request")
	}
	k := &saved{job: j}
	calls := 0
	confirm := func(observed nativejob.Object) (nativejob.Progress, error) {
		calls++
		if !observed.Same(j) {
			t.Fatal("changed job")
		}
		return nativejob.Progress{Confirmed: true, Status: *observed.Status}, nil
	}
	published := func() { t.Fatal("repeated API write") }
	if _, err := reconcile(t.Context(), k, confirm, j.Metadata.Name, uid+"9", true, published); err == nil || calls != 0 {
		t.Fatal("wrong UID")
	}
	if result, err := reconcile(t.Context(), k, confirm, j.Metadata.Name, j.Metadata.UID, true, published); err != nil || !result.Same(j) || calls != 1 {
		t.Fatal("could not reconcile completed rollback", err)
	}
	wrong := func(nativejob.Object) (nativejob.Progress, error) {
		return nativejob.Progress{Status: nativejob.Status{Generation: 1, Phase: "Refused"}, Confirmed: true}, nil
	}
	if _, err := reconcile(t.Context(), k, wrong, j.Metadata.Name, j.Metadata.UID, true, published); err == nil {
		t.Fatal("foreign result")
	}
	if _, err := reconcile(t.Context(), k, confirm, j.Metadata.Name, j.Metadata.UID, false, published); err == nil || calls != 1 {
		t.Fatal("could dispatch terminal job")
	}
}

func TestExplicitInputsOnly(t *testing.T) {
	for _, args := range [][]string{nil, {"start", "cfg", "/decision", "/state", "native-" + strings.Repeat("a", 32), "uid"},
		{"accept", "/cfg", "/decision", "/state", "native-" + strings.Repeat("a", 32), "uid"},
		{"finish", "/cfg", "/decision", "/state", "--all", "uid"}} {
		if run(t.Context(), args, io.Discard) == nil {
			t.Fatal(args)
		}
	}
}
