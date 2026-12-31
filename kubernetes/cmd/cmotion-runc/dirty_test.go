package main

import (
	"bytes"
	"crypto/sha256"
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
	t.Run("default", func(t *testing.T) { testTransferPreDumps(t, "-tracked", "-tracked-pages") })
	t.Run("pages", func(t *testing.T) { testTransferPreDumps(t, "-tracked-pages", "-tracked") })
}

func testTransferPreDumps(t *testing.T, mode, other string) {
	src, dst := preDumpFixture(t)
	var prior string
	var frames [][]byte
	for i, round := range rounds {
		var data, ack bytes.Buffer
		if err := layer(src, "cmotion-send"+mode, round, nil, &data); err != nil {
			t.Fatal(err)
		}
		frames = append(frames, data.Bytes())
		for _, wrong := range []string{"", "-pages", other} {
			if layer(dst, "cmotion-receive"+wrong, round, bytes.NewReader(data.Bytes()), io.Discard) == nil {
				t.Fatal("implicit format switch", mode, wrong)
			}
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
		if layer(dst, "cmotion-receive"+mode, round, &invalid, io.Discard) == nil {
			t.Fatal("wrong descriptor set")
		}
		if err = layer(dst, "cmotion-receive"+mode, round, &data, &ack); err != nil {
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
	tk := ticket{DirtyPages: true, PageBlocks: mode == "-tracked-pages"}
	wrong := tk
	wrong.PageBlocks = !tk.PageBlocks
	if verifySeal(dir) == nil || tk.verifyCheckpoint(dir) != nil || wrong.verifyCheckpoint(dir) == nil {
		t.Fatal("missing mode isolation")
	}
	parent := filepath.Join(dir, "images", "parent", "parent")
	if err := os.WriteFile(filepath.Join(parent, "pagemap-1.img"), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if tk.verifyCheckpoint(dir) == nil {
		t.Fatal("corrupt ancestor")
	}
	// Restore a lost staging area from the same three private frames.
	if err := os.Mkdir(dst, 0700); err != nil {
		t.Fatal(err)
	}
	for i, frame := range frames {
		if err := layer(dst, "cmotion-receive"+mode, rounds[i], bytes.NewReader(frame), io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := tk.checkpointDigest(filepath.Join(dst, "final")); err != nil || got != prior {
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

func TestNoUnverifiedPreDumpLinks(t *testing.T) {
	for _, kind := range []string{"extra", "page-link", "directory-link", "unexpected-parent", "corrupt-page", "corrupt-map"} {
		t.Run(kind, func(t *testing.T) {
			src, dst := preDumpFixture(t)
			for _, name := range rounds[:2] {
				var data bytes.Buffer
				if err := layer(src, "cmotion-send-tracked", name, nil, &data); err != nil {
					t.Fatal(err)
				}
				if err := layer(dst, "cmotion-receive-tracked", name, &data, io.Discard); err != nil {
					t.Fatal(err)
				}
			}
			var data, ack bytes.Buffer
			if err := layer(src, "cmotion-send-tracked", "final", nil, &data); err != nil {
				t.Fatal(err)
			}
			prior := filepath.Join(dst, "delta", "parent")
			page := filepath.Join(prior, "pages-1.img")
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			switch kind {
			case "extra":
				check(os.WriteFile(filepath.Join(prior, "stray"), []byte("file"), 0600))
			case "page-link":
				check(os.Remove(page))
				check(os.Symlink(filepath.Join(src, "initial", "pages-1.img"), page))
			case "directory-link":
				check(os.Rename(prior, prior+".old"))
				check(os.Symlink(prior+".old", prior))
			case "unexpected-parent":
				check(os.Mkdir(filepath.Join(prior, "parent"), 0700))
			case "corrupt-page":
				check(os.WriteFile(page, bytes.Repeat([]byte("x"), os.Getpagesize()), 0600))
			case "corrupt-map":
				check(os.WriteFile(filepath.Join(prior, "pagemap-1.img"), []byte("other"), 0600))
			}
			if err := layer(dst, "cmotion-receive-tracked", "final", &data, &ack); err == nil || ack.Len() != 0 || !absent(filepath.Join(dst, "final")) {
				t.Fatal("invalid ancestor was published or acknowledged")
			}
		})
	}
}

func TestPageSealOrderLengthAndTamper(t *testing.T) {
	var contents, want bytes.Buffer
	for i := range 9 {
		n := extentSize
		if i == 8 {
			n = os.Getpagesize()
		}
		data := bytes.Repeat([]byte{byte(i)}, n)
		contents.Write(data)
		h := sha256.Sum256(data)
		want.Write(h[:])
	}
	src, _ := preDumpFixture(t)
	path := filepath.Join(src, "initial", "pages-1.img")
	if err := os.WriteFile(path, contents.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var got bytes.Buffer
	size := int64(contents.Len())
	if err := writePageDigests(&got, f, size); err != nil || !bytes.Equal(got.Bytes(), want.Bytes()) {
		t.Fatal("missing or reordered checksum", err)
	}
	for _, wrong := range []int64{0, -1, size - 1, size + 1, native.MaxInitialPages + 1} {
		if writePageDigests(io.Discard, f, wrong) == nil {
			t.Fatal("accepted length", wrong)
		}
	}
	final := filepath.Join(src, "final")
	old, err := trackedSeal(final, 2, true, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, at := range []int{0, extentSize, 3*extentSize - 1, contents.Len() - 1} {
		contents.Bytes()[at] ^= 1
		if err := os.WriteFile(path, contents.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		next, err := trackedSeal(final, 2, true, true)
		if err != nil || old.Digest == next.Digest || old.Parent == next.Parent {
			t.Fatal("mutated page history", err)
		}
		contents.Bytes()[at] ^= 1
	}
}
