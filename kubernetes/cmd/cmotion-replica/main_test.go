package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var tx = strings.Repeat("a", 64)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fixture(t *testing.T, source bool) volume {
	t.Helper()
	v := volume{t.TempDir(), os.Geteuid(), os.Getegid()}
	check(t, os.Chmod(v.dir, 0700))
	if source {
		root := filepath.Join(v.dir, "active", "appendonlydir")
		check(t, os.MkdirAll(root, 0755))
		for _, name := range names {
			check(t, os.WriteFile(filepath.Join(root, name), []byte(name), 0640))
		}
	}
	return v
}

func transfer(t *testing.T, src, dst volume, round string, prior []byte) []byte {
	t.Helper()
	var raw, ack bytes.Buffer
	check(t, src.run("send", tx, round, bytes.NewReader(prior), &raw))
	if dst.run("receive", strings.Repeat("b", 64), round, bytes.NewReader(raw.Bytes()), &ack) == nil {
		t.Fatal("foreign transfer accepted")
	}
	var altered frame
	check(t, json.Unmarshal(raw.Bytes(), &altered))
	altered.Tails[1][0] ^= 1
	bad, err := json.Marshal(altered)
	check(t, err)
	if dst.run("receive", tx, round, bytes.NewReader(bad), &ack) == nil {
		t.Fatal("corrupt delta published")
	}
	check(t, dst.run("receive", tx, round, bytes.NewReader(raw.Bytes()), &ack))
	if dst.run("receive", tx, round, bytes.NewReader(raw.Bytes()), &ack) == nil {
		t.Fatal("replay replaced installed files")
	}
	return ack.Bytes()
}

func TestFencedReplication(t *testing.T) {
	src, dst := fixture(t, true), fixture(t, false)
	ack := transfer(t, src, dst, "initial", nil)
	if dst.run("activate", tx, "initial", bytes.NewReader(ack), nil) == nil {
		t.Fatal("activated incomplete layer")
	}
	for _, r := range []string{"delta", "final"} {
		f, err := os.OpenFile(filepath.Join(src.dir, "active", "appendonlydir", names[1]), os.O_APPEND|os.O_WRONLY, 0)
		check(t, err)
		_, err = f.Write([]byte(r))
		check(t, err)
		check(t, f.Close())
		ack = transfer(t, src, dst, r, ack)
		var receipt receipt
		check(t, json.Unmarshal(ack, &receipt))
		if receipt.Bytes != len(r) {
			t.Fatal(receipt)
		}
	}
	guard := retirePair(t, src, dst, "", ack)
	if _, err := os.Stat(filepath.Join(src.dir, "active")); !os.IsNotExist(err) {
		t.Fatal("old path still exposed")
	}
	if dst.run("activate", tx, "final", bytes.NewReader(ack), nil) == nil {
		t.Fatal("unguarded publication")
	}
	observe(t, dst, "publish", request{Receipt: ack, Expected: &guard})
	if dst.run("activate", tx, "final", bytes.NewReader(ack), nil) == nil {
		t.Fatal("replay")
	}
	a, _, err := src.read(filepath.Join(src.dir, tx+"-retired"))
	check(t, err)
	b, _, err := dst.read(filepath.Join(dst.dir, "active"))
	check(t, err)
	if a != b {
		t.Fatal("contents or metadata changed")
	}
}

func TestRefuseUnqualifiedStorage(t *testing.T) {
	for _, op := range []string{"symlink", "alias", "mode", "rewrite", "missing", "extra", "stale", "growth", "busy"} {
		t.Run(op, func(t *testing.T) {
			src, dst := fixture(t, true), fixture(t, false)
			ack := transfer(t, src, dst, "initial", nil)
			dir := filepath.Join(src.dir, "active", "appendonlydir")
			path := filepath.Join(dir, names[1])
			switch op {
			case "symlink":
				check(t, os.Remove(path))
				check(t, os.Symlink(names[0], path))
			case "alias":
				check(t, os.Link(path, filepath.Join(src.dir, "alias")))
			case "mode":
				check(t, os.Chmod(path, 0666))
			case "rewrite":
				check(t, os.WriteFile(path, []byte(strings.Repeat("x", 80)), 0640))
			case "missing":
				check(t, os.Remove(path))
			case "extra":
				check(t, os.WriteFile(filepath.Join(dir, "rewrite"), nil, 0600))
			case "growth":
				check(t, os.Truncate(path, maxSize+1))
			case "stale":
				check(t, os.WriteFile(filepath.Join(dst.dir, tx+"-initial", "appendonlydir", names[1]), nil, 0640))
			case "busy":
				check(t, os.Mkdir(filepath.Join(dst.dir, "active"), 0700))
			}
			var f, resp bytes.Buffer
			err := src.run("send", tx, "delta", bytes.NewReader(ack), &f)
			if op == "stale" || op == "busy" {
				check(t, err)
				err = dst.run("receive", tx, "delta", &f, &resp)
			}
			if err == nil {
				t.Fatal("unqualified transfer succeeded")
			}
		})
	}
}
