//go:build cmotion_postexit

package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/postexit"
)

func TestTerminalContract(t *testing.T) {
	e := postexit.Evidence{Action: postexit.Action, NamespaceUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", ServiceUID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
		SourceUID: srcUID, UID: dstUID, Name: "copy-111111111111", Tx: strings.Repeat("1", 64),
		ID: cid, Sandbox: strings.Repeat("3", 64), Digest: strings.Repeat("4", 64),
		StartedAt: 10e9, FinishedAt: 20e9, Status: "CONTAINER_EXITED/0", VerifiedLogs: true, RetryRefused: true, GateClosed: true, ServiceWithdrawn: true}
	p := postexit.Permit{Evidence: e, Issued: 21, Expires: 111}
	s := spec{kind: "container", uid: dstUID, name: e.Name, sandbox: e.Sandbox}
	original := ticket{SourceUID: srcUID, Target: profile{UID: dstUID, Pod: e.Name, Container: "catalog", Image: redisImage, QoS: "Burstable", Digest: e.Digest}}
	fresh := strings.Repeat("5", 64)
	if !s.permitsExit(p, fresh, original, 22) || s.permitsExit(p, cid, original, 22) || s.permitsExit(p, fresh, original, 111) {
		t.Fatal("unexpected task or lifetime")
	}
	for i, edit := range []func(*spec, *ticket){
		func(s *spec, k *ticket) { s.sandbox = fresh },
		func(s *spec, k *ticket) { s.group = &reservation{} },
		func(s *spec, k *ticket) { s.annotations = object{"org.criu.config": "restore.conf"} },
		func(s *spec, k *ticket) { k.Target.CSI = true },
		func(s *spec, k *ticket) { k.Target.SystemdCgroup = true },
		func(s *spec, k *ticket) { k.Target.Container = "memcached" },
		func(s *spec, k *ticket) { k.Target.Digest = fresh },
		func(s *spec, k *ticket) { k.SourceUID = dstUID },
		func(s *spec, k *ticket) { k.Transfer = e.Tx },
	} {
		c, k := s, original
		edit(&c, &k)
		if c.permitsExit(p, fresh, k, 22) {
			t.Fatal("changed reservation", i)
		}
	}
}

func TestOneFreshAttempt(t *testing.T) {
	d := t.TempDir()
	other := strings.Repeat("5", 64)
	try := func(op, id string) error { return claimEmptyStart(d, op, id, cid) }
	if try("create", other) == nil {
		t.Fatal("no original claim")
	}
	if err := os.Mkdir(filepath.Join(d, "claimed"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, "claimed", "id"), []byte(cid), 0600); err != nil {
		t.Fatal(err)
	}
	if try("create", other) == nil {
		t.Fatal("no original start")
	}
	if err := os.Mkdir(filepath.Join(d, "started"), 0700); err != nil {
		t.Fatal(err)
	}
	if try("start", other) == nil {
		t.Fatal("start before create")
	}
	for _, op := range []string{"create", "start"} {
		var ok atomic.Int32
		done := make(chan struct{})
		for range 8 {
			go func() {
				if try(op, other) == nil {
					ok.Add(1)
				}
				done <- struct{}{}
			}()
		}
		for range 8 {
			<-done
		}
		if ok.Load() != 1 || try(op, other) == nil || try("start", strings.Repeat("9", 64)) == nil {
			t.Fatal("repeated claim", op)
		}
	}
	if saved, err := os.ReadFile(filepath.Join(d, "claimed", "id")); err != nil || string(saved) != cid {
		t.Fatal("changed original claim")
	}
}
