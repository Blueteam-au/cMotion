package main

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
)

func TestExplicitControllerScope(t *testing.T) {
	for _, args := range []string{
		"", "--workloads demo", "--kubeconfig /etc/cmotion/kube",
		"--kubeconfig ./dev --workloads demo",
		"--kubeconfig /k --workloads *",
		"--kubeconfig /k --workloads demo,",
		"--kubeconfig /k --workloads demo --interval 0",
		"--kubeconfig /k --workloads demo --namespace=",
		"--kubeconfig /k --workloads demo --cmotion ./untrusted",
		"--kubeconfig /k --workloads demo move",
	} {
		if _, err := parse(strings.Fields(args)); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
	opt, err := parse([]string{"--kubeconfig", "/etc/cmotion/kube", "--workloads", "demo,registry", "--once", "--namespace", "ops"})
	if err != nil || !opt.once || opt.client.Namespace != "ops" || !slices.Equal(opt.allowed, []string{"demo", "registry"}) {
		t.Fatalf("%+v %v", opt, err)
	}
}

func TestOnlyOneReconcilerCanUseTheController(t *testing.T) {
	cfg, err := os.CreateTemp(t.TempDir(), "config-")
	if err != nil {
		t.Fatal(err)
	}
	defer cfg.Close()
	o, err := parse([]string{"--kubeconfig", "/unused", "--config", cfg.Name(), "--workloads", "demo", "--once"})
	if err != nil {
		t.Fatal(err)
	}
	// The canceled context keeps the test off the host and the network.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := syscall.Flock(int(cfg.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, o); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("expected lock contention, got %v", err)
	}
	if err := syscall.Flock(int(cfg.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, o); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(cfg.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("operator retained its lock after shutdown: %v", err)
	}
}
