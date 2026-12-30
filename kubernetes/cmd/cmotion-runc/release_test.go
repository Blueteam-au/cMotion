package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func releaseFixture(t *testing.T) (string, release, ticket) {
	t.Helper()
	base := t.TempDir()
	tx := strings.Repeat("c", 64)
	dir := filepath.Join(base, dstUID)
	image := filepath.Join(base, "staging", tx, "final")
	for _, path := range []string{image, filepath.Join(dir, "claimed")} {
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "claimed", "id"), []byte(cid), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(image, "inventory.img"), []byte("a sealed frame"), 0600); err != nil {
		t.Fatal(err)
	}
	hash, err := digest(image)
	if err != nil {
		t.Fatal(err)
	}
	r := release{dstUID, cid, tx, hash}
	input := ticket{SourceUID: srcUID, Transfer: tx, Target: profile{Container: "redis", QoS: "Burstable", UID: dstUID}}
	return base, r, input
}

func TestReleaseOneShot(t *testing.T) {
	base, r, ticket := releaseFixture(t)
	dir := filepath.Join(base, dstUID)
	var wg sync.WaitGroup
	results := make(chan error, 5)
	for range cap(results) {
		wg.Go(func() { results <- r.install(base, ticket) })
	}
	wg.Wait()
	close(results)
	count := 0
	for err := range results {
		if err == nil {
			count++
		}
	}
	if count != 1 || verifySeal(dir) != nil || checkRelease(dir, dstUID, cid, r.Tx) != nil {
		t.Fatal("expected exactly one verified release", count)
	}
	if r.install(base, ticket) == nil || checkRelease(dir, dstUID, cid, r.ID) == nil ||
		checkRelease(dir, srcUID, cid, r.Tx) == nil || checkRelease(dir, dstUID, r.Tx, r.Tx) == nil {
		t.Fatal("replay or foreign receipt")
	}
	if err := os.WriteFile(filepath.Join(dir, "digest"), []byte(cid), 0600); err != nil {
		t.Fatal(err)
	}
	if checkRelease(dir, dstUID, cid, r.Tx) == nil {
		t.Fatal("changed digest")
	}
}

func TestReleaseRefusal(t *testing.T) {
	for _, name := range []string{"cancel", "images", "started", "digest.tmp", "release.json", "claim", "ticket", "config", "content", "link", "path", "transfer"} {
		t.Run(name, func(t *testing.T) {
			base, r, ticket := releaseFixture(t)
			dir := filepath.Join(base, dstUID)
			stage := filepath.Join(base, "staging", r.Tx, "final")
			switch name {
			case "claim":
				r.ID = r.Tx
			case "ticket":
				ticket.Target.UID = srcUID
			case "config":
				ticket.Target.ConfigDigest = cid
			case "content":
				r.Digest = cid
			case "link":
				if err := os.Rename(stage, stage+"-other"); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(stage+"-other", stage); err != nil {
					t.Fatal(err)
				}
			case "path":
				r.Tx = "../escape"
			case "transfer":
				ticket.Transfer = cid
			default:
				if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if r.install(base, ticket) == nil || !absent(filepath.Join(dir, "digest")) {
				t.Fatal("unexpected restore permission")
			}
		})
	}
}

func TestControllerReleaseProfile(t *testing.T) {
	_, _, input := releaseFixture(t)
	input.Replica, input.DirectCRI = true, true
	input.Target.Pod, input.Target.Image, input.Target.ConfigDigest = "store-0", redisImage, strings.Repeat("d", 64)
	if err := input.validate(input.Target); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*ticket){
		func(t *ticket) { t.Replica = false },
		func(t *ticket) { t.Target.Pod = "unrelated" },
		func(t *ticket) { t.Transfer = "" },
		func(t *ticket) { t.DirectCRI = false },
		func(t *ticket) { t.Target.Image = "changed" },
		func(t *ticket) { t.Target.ConfigDigest = "" },
		func(t *ticket) { t.Target.CSI = true },
		func(t *ticket) { t.Target.SystemdCgroup = true },
		func(t *ticket) { t.DirtyPages = true },
	} {
		bad := input
		edit(&bad)
		if bad.validate(bad.Target) == nil {
			t.Fatal("unqualified replica transfer")
		}
	}
}
