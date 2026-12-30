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

func makeTree(t *testing.T) (volume, string) {
	t.Helper()
	src := fixture(t, false)
	folder := filepath.Join(src.dir, "active", "db")
	check(t, os.MkdirAll(filepath.Join(folder, "base", "1"), 0700))
	check(t, os.Mkdir(filepath.Join(folder, "empty"), 0700))
	check(t, os.WriteFile(filepath.Join(folder, "base", "1", "rel"), bytes.Repeat([]byte{'x'}, native.BlockSize*3), 0600))
	check(t, os.WriteFile(filepath.Join(folder, "drop"), []byte("drop"), 0600))
	check(t, os.WriteFile(filepath.Join(folder, "empty-file"), nil, 0600))
	return src, folder
}

func encode(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	check(t, err)
	return data
}

func runTree(t *testing.T, v volume, op, label string, prior []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	check(t, v.run("tree-"+op, tx, label, bytes.NewReader(prior), &out))
	return out.Bytes()
}

func TestMutableTree(t *testing.T) {
	src, dir := makeTree(t)
	dst := fixture(t, false)
	var prior []byte
	var previous string
	send := func(label string, want int) {
		t.Helper()
		frame := runTree(t, src, "send", label, prior)
		prior = runTree(t, dst, "receive", label, frame)
		var r treeReceipt
		check(t, json.Unmarshal(prior, &r))
		if r.Round != label || r.Tx != tx || r.Base != previous || r.Bytes != want || r.Root == previous {
			t.Fatalf("wrong delta %+v", r)
		}
		previous = r.Root
		if err := dst.run("tree-receive", tx, label, bytes.NewReader(frame), io.Discard); err == nil {
			t.Fatal("duplicate layer")
		}
		if label != "final" && dst.run("tree-activate", tx, label, bytes.NewReader(prior), io.Discard) == nil {
			t.Fatal("live image activated")
		}
	}
	send("initial", native.BlockSize+4)
	file := filepath.Join(dir, "base", "1", "rel")
	f, err := os.OpenFile(file, os.O_WRONLY, 0)
	check(t, err)
	_, err = f.WriteAt([]byte("new"), int64(native.BlockSize+73))
	check(t, err)
	check(t, f.Close())
	check(t, os.Remove(filepath.Join(dir, "drop")))
	check(t, os.Rename(filepath.Join(dir, "empty-file"), filepath.Join(dir, "renamed")))
	send("delta", native.BlockSize)
	check(t, os.Truncate(file, int64(native.BlockSize+3)))
	check(t, os.WriteFile(filepath.Join(dir, "new"), []byte("update"), 0640))
	send("final", 9)
	guard := retirePair(t, src, dst, "tree-", prior)
	if dst.run("tree-activate", tx, "final", bytes.NewReader(prior), io.Discard) == nil {
		t.Fatal("unguarded publication")
	}
	observe(t, dst, "tree-publish", request{Receipt: prior, Expected: &guard})
	if _, err = os.Lstat(filepath.Join(src.dir, "active")); !os.IsNotExist(err) {
		t.Fatal("still exposed")
	}
	list, _, err := dst.scan(filepath.Join(dst.dir, "active"))
	check(t, err)
	if list.digest() != previous {
		t.Fatal("readback changed")
	}
	if dst.run("tree-activate", tx, "final", bytes.NewReader(prior), io.Discard) == nil {
		t.Fatal("duplicate activation")
	}
}

func TestStageOnlyLiveFramesAndPinOriginalCapture(t *testing.T) {
	src, dir := makeTree(t)
	dst := fixture(t, false)
	digest := runTree(t, src, "stage", "initial", nil)
	check(t, os.WriteFile(filepath.Join(dir, "drop"), []byte("new writes"), 0600))
	wire, err := os.ReadFile(filepath.Join(src.dir, tx+"-tree-initial.frame"))
	check(t, err)
	if native.Hash(wire) != string(digest) {
		t.Fatal("mutable staged source frame")
	}
	prior := runTree(t, dst, "receive", "initial", wire)
	got, err := os.ReadFile(filepath.Join(dst.dir, tx+"-tree-initial", "db", "drop"))
	check(t, err)
	if string(got) != "drop" {
		t.Fatal("captured future writes")
	}
	runTree(t, src, "stage", "delta", prior)
	for _, label := range []string{"initial", "delta", "final"} {
		if src.run("tree-stage", tx, label, bytes.NewReader(prior), io.Discard) == nil {
			t.Fatal("allowed duplicate or final staging", label)
		}
	}
}

func TestTreeRejectsAlteredOrUnconfinedLayer(t *testing.T) {
	src, dir := makeTree(t)
	dst := fixture(t, false)
	body := runTree(t, src, "send", "initial", nil)
	for _, edit := range []func(*delta){
		func(d *delta) { d.Current.Tx = strings.Repeat("d", 64) },
		func(d *delta) { d.Current.Bytes++ },
		func(d *delta) { d.Current.Base = tx },
		func(d *delta) { d.Files[1].Name = "../escape" },
		func(d *delta) { d.Files[1].Name = "/absolute" },
		func(d *delta) { d.Files[1].Mode = 0777 },
		func(d *delta) { d.Files[2].Name = d.Files[1].Name },
		func(d *delta) { d.Files[1].Name = "missing/inner" },
		func(d *delta) {
			for k := range d.Blocks {
				delete(d.Blocks, k)
				break
			}
		},
		func(d *delta) {
			for k := range d.Blocks {
				d.Blocks[k][0] ^= 0xff
				break
			}
		},
		func(d *delta) { d.Blocks[native.Hash([]byte("orphan"))] = []byte("orphan"); d.Current.Bytes += 6 },
		func(d *delta) { d.Files[len(d.Files)-1].Size = maxTree + 1 },
	} {
		var d delta
		check(t, json.Unmarshal(body, &d))
		edit(&d)
		d.Current.Root = d.Files.digest()
		if dst.run("tree-receive", tx, "initial", bytes.NewReader(encode(t, d)), io.Discard) == nil {
			t.Fatal("invalid tree accepted")
		}
	}
	for _, b := range [][]byte{body[:len(body)-4], append(bytes.Clone(body), []byte("{}")...)} {
		if dst.run("tree-receive", tx, "initial", bytes.NewReader(b), io.Discard) == nil {
			t.Fatal("bad framing")
		}
	}
	before := runTree(t, dst, "receive", "initial", body)
	check(t, os.WriteFile(filepath.Join(dst.dir, tx+"-tree-initial", "db", "drop"), []byte("changed"), 0600))
	next := runTree(t, src, "send", "delta", before)
	if dst.run("tree-receive", tx, "delta", bytes.NewReader(next), io.Discard) == nil {
		t.Fatal("stale copy")
	}
	for _, fn := range []func(string) error{
		func(p string) error { return os.Symlink("/outside", p) },
		func(p string) error { return os.Link(filepath.Join(dir, "drop"), p) },
		func(p string) error {
			if err := os.WriteFile(p, nil, 0600); err != nil {
				return err
			}
			return os.Chmod(p, 0666)
		},
	} {
		p := filepath.Join(dir, "unsafe")
		check(t, fn(p))
		if _, _, err := src.scan(filepath.Join(src.dir, "active")); err == nil {
			t.Fatal("unsafe source accepted")
		}
		check(t, os.Remove(p))
	}
}
