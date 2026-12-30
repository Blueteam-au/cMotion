package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

func preDumpFixture(t *testing.T) (string, string) {
	t.Helper()
	base := t.TempDir()
	src, dst := filepath.Join(base, "worker-a", cid), filepath.Join(base, "worker-b", cid)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.MkdirAll(dst, 0700))
	for i, round := range rounds {
		d := filepath.Join(src, round)
		must(os.MkdirAll(d, 0700))
		files := map[string]string{"inventory.img": "inventory", "pages-1.img": strings.Repeat("a", os.Getpagesize()), "pagemap-1.img": "map-" + round}
		if i == 2 {
			files["pstree.img"] = "tree"
			files["descriptors.json"] = `["/dev/null","pipe:[10]","pipe:[11]"]`
		}
		for name, text := range files {
			must(os.WriteFile(filepath.Join(d, name), []byte(text), 0600))
		}
		if i > 0 {
			must(os.Symlink("../"+rounds[i-1], filepath.Join(d, "parent")))
		}
	}
	return src, dst
}

func TestTransferPreDumps(t *testing.T) {
	src, dst := preDumpFixture(t)
	var prior string
	var frames [][]byte
	for i, round := range rounds {
		var data, ack bytes.Buffer
		if err := layer(src, "cmotion-send-tracked", round, nil, &data); err != nil {
			t.Fatal(err)
		}
		frames = append(frames, data.Bytes())
		if layer(dst, "cmotion-receive", round, bytes.NewReader(data.Bytes()), io.Discard) == nil {
			t.Fatal("implicit format switch")
		}
		msg, err := native.Receive(bytes.NewReader(data.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			if _, err := msg.Image.Install(t.TempDir(), nil); err == nil {
				t.Fatal("partial tree installed as full")
			}
			msg.Descriptors = []byte(`["/dev/null","pipe:[10]","pipe:[11]"]`)
		} else {
			msg.Descriptors = nil
		}
		var invalid bytes.Buffer
		if err = native.Send(&invalid, msg); err != nil {
			t.Fatal(err)
		}
		if layer(dst, "cmotion-receive-tracked", round, &invalid, io.Discard) == nil {
			t.Fatal("wrong descriptor set")
		}
		if err = layer(dst, "cmotion-receive-tracked", round, &data, &ack); err != nil {
			t.Fatal(err)
		}
		var r trackedReceipt
		if err = json.Unmarshal(ack.Bytes(), &r); err != nil || r.Digest == "" || r.PageBytes != int64(os.Getpagesize()) ||
			r.Method != []string{"pre-dump", "pre-dump", "incremental"}[i] || r.Parent != prior {
			t.Fatal(r, err)
		}
		prior = r.Digest
	}
	// Renaming the final directory is sufficient. No link can escape it
	// and removing the staging tree cannot strand the restore.
	dir := t.TempDir()
	if err := os.Rename(filepath.Join(dst, "final"), filepath.Join(dir, "images")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dst); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "digest"), []byte(prior), 0600); err != nil {
		t.Fatal(err)
	}
	if verifySeal(dir) == nil || verifyCheckpoint(dir, true) != nil {
		t.Fatal("missing mode isolation")
	}
	parent := filepath.Join(dir, "images", "parent", "parent")
	if err := os.WriteFile(filepath.Join(parent, "pagemap-1.img"), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if verifyCheckpoint(dir, true) == nil {
		t.Fatal("corrupt ancestor")
	}
	// Restore a lost staging area from the same three private frames.
	if err := os.Mkdir(dst, 0700); err != nil {
		t.Fatal(err)
	}
	for i, frame := range frames {
		if err := layer(dst, "cmotion-receive-tracked", rounds[i], bytes.NewReader(frame), io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := checkpointDigest(filepath.Join(dst, "final"), true); err != nil || got != prior {
		t.Fatal("changed replay", err)
	}
}

func TestRefuseUntrustedParent(t *testing.T) {
	for _, link := range []string{"/tmp", "../elsewhere", "../delta/../initial", "./../initial"} {
		src, _ := preDumpFixture(t)
		p := filepath.Join(src, "delta", "parent")
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(link, p); err != nil {
			t.Fatal(err)
		}
		if layer(src, "cmotion-send-tracked", "final", nil, io.Discard) == nil {
			t.Fatal("unexpected ancestry")
		}
	}
	src, dst := preDumpFixture(t)
	if err := os.Symlink(filepath.Join(src, "initial"), filepath.Join(dst, "initial")); err != nil {
		t.Fatal(err)
	}
	if layer(dst, "cmotion-receive-tracked", "delta", nil, io.Discard) == nil {
		t.Fatal("symlinked prior directory")
	}
	if err := os.WriteFile(filepath.Join(src, "initial", "pstree.img"), []byte("tree"), 0600); err != nil {
		t.Fatal(err)
	}
	if layer(src, "cmotion-send-tracked", "initial", nil, io.Discard) == nil {
		t.Fatal("mixed full and partial")
	}
}
