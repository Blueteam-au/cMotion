//go:build integration

package kube

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestInstalledAPI uses the installed CRDs in a new, temporary namespace.
// No cMotion process, host, operator or real workload is needed.
func TestInstalledAPI(t *testing.T) {
	cfg := os.Getenv("CMOTION_TEST_KUBECONFIG")
	if !filepath.IsAbs(cfg) {
		t.Fatal("set CMOTION_TEST_KUBECONFIG to an absolute path for a disposable cluster")
	}
	ctx := t.Context()
	k := Kubectl{Kubeconfig: cfg}
	var ns struct{ Metadata Metadata }
	err := k.run(ctx, map[string]any{
		"apiVersion": "v1", "kind": "Namespace",
		"metadata": Metadata{GenerateName: "cmotion-test-"},
	}, &ns, "create", "-f", "-")
	if err != nil {
		t.Fatal(err)
	}
	k.Namespace = ns.Metadata.Name
	if !strings.HasPrefix(k.Namespace, "cmotion-test-") || ns.Metadata.UID == "" {
		t.Fatalf("unexpected temporary namespace %q", k.Namespace)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		var current struct{ Metadata Metadata }
		if err := k.run(ctx, nil, &current, "get", "namespace", k.Namespace); err != nil || current.Metadata.UID != ns.Metadata.UID {
			t.Errorf("cannot verify test namespace %s for cleanup: %v", k.Namespace, err)
			return
		}
		cmd := exec.CommandContext(ctx, "kubectl", "--kubeconfig="+cfg, "delete", "namespace", k.Namespace, "--wait=false")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("delete %s: %v %s", k.Namespace, err, out)
		}
	})

	var w Workload
	err = k.run(ctx, map[string]any{
		"apiVersion": version, "kind": "MotionWorkload",
		"metadata": Metadata{Name: "demo"}, "spec": WorkloadSpec{Nodes: []string{"a", "b"}},
	}, &w, "create", "-f", "-")
	if err != nil {
		t.Fatal(err)
	}
	report := WorkloadStatus{ObservedGeneration: w.Metadata.Generation, Phase: "Owned", Owner: "a", OwnerGeneration: generation}
	if _, err := k.Publish(ctx, w, report); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := (Command{Action: "move", Name: "demo"}).Run(ctx, k, &out); err != nil {
		t.Fatal(err)
	}
	items, err := k.Migrations(ctx)
	if err != nil || len(items) != 1 {
		t.Fatalf("expected one migration: %v %v", items, err)
	}
	m := items[0]
	if m.Metadata.Namespace != k.Namespace || m.Metadata.UID == "" || m.Spec.SourceGeneration != generation ||
		m.Spec.Target != "b" || m.Status != nil || !strings.HasPrefix(out.String(), m.Metadata.Name+" ") {
		t.Fatalf("unexpected submitted migration: %+v", m)
	}
	patch := exec.CommandContext(ctx, "kubectl", "--kubeconfig="+cfg, "-n", k.Namespace,
		"patch", migrations, m.Metadata.Name, "--type=merge", "-p", `{"spec":{"target":"c"}}`)
	if out, err := patch.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("immutable")) {
		t.Fatalf("expected immutable spec rejection: %v %s", err, out)
	}
	claim := Status{ObservedGeneration: m.Metadata.Generation, Phase: "Running", Reason: "Claimed", TransactionID: m.transactionID()}
	claimed, err := k.SetStatus(ctx, m, claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := k.SetStatus(ctx, m, claim); err == nil {
		t.Fatal("stale resource version accepted")
	}
	hold := int64(1039)
	result := Status{
		ObservedGeneration: m.Metadata.Generation, TransactionID: m.transactionID(), Phase: "Succeeded", Reason: "Committed",
		Rounds: 2, DeltaMS: 44, TargetDeltaMS: 50, EstimatedPauseMS: 914,
		PauseMS: &hold, PauseLimitMS: 999, PauseOutcome: "over-limit", GuardPhase: "committing",
	}
	if _, err := k.SetStatus(ctx, claimed, result); err != nil {
		t.Fatal(err)
	}
	got, err := k.Get(ctx, m.Metadata.Name)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Status, &result) {
		t.Errorf("status did not round-trip: got %+v want %+v", got.Status, result)
	}
	plan, err := (Command{Action: "evacuate", Name: "a", Wait: true, MaxPauseMS: 750}).plan([]Workload{
		{Metadata: w.Metadata, Spec: w.Spec, Status: report},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range plan {
		saved, err := k.Create(ctx, request)
		if err != nil || saved.Spec != request.Spec || saved.Spec.MaxPauseMS != 750 {
			t.Fatalf("%s policy did not round-trip: %+v %v", request.Spec.Action, saved.Spec, err)
		}
	}
}
