//go:build cmotion_pair && linux && (amd64 || arm64)

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

// Set TMPDIR to a scratch directory on a disposable verity-enabled
// filesystem. No device or mount operations are performed here.
func TestKernelPageSeal(t *testing.T) {
	if os.Getenv("CMOTION_TEST_VERITY") != "1" {
		t.Skip("requires an explicit fs-verity scratch filesystem")
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "pages-1.img")
	size := int64(native.MaxInitialPages + os.Getpagesize())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	makeFile := func(last byte) {
		t.Helper()
		f, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		check(err)
		_, err = f.WriteAt([]byte{last}, size-1)
		check(err)
		check(f.Close())
	}
	measure := func() []byte {
		t.Helper()
		f, err := os.Open(file)
		check(err)
		defer f.Close()
		var b bytes.Buffer
		check(writePageDigests(&b, f, size))
		return b.Bytes()
	}
	makeFile(7)
	ordinary := measure()
	check(enableInitial(dir))
	sealed := measure()
	if !bytes.HasPrefix(sealed, []byte("fsverity-sha256:")) || len(sealed) != len("fsverity-sha256:")+sha256.Size || bytes.Equal(ordinary, sealed) {
		t.Fatal("undistinguished measurement")
	}
	if f, err := os.OpenFile(file, os.O_WRONLY, 0); err == nil {
		f.Close()
		t.Fatal("sealed image opened for writing")
	} else if !errors.Is(err, syscall.EPERM) && !errors.Is(err, syscall.EACCES) {
		t.Fatal(err)
	}
	f, err := os.Open(file)
	check(err)
	n, err := io.Copy(io.Discard, f)
	check(err)
	check(f.Close())
	if n != size || !bytes.Equal(sealed, measure()) {
		t.Fatal("sealed read changed")
	}
	check(os.Remove(file))
	makeFile(7)
	if bytes.Equal(measure(), sealed) {
		t.Fatal("unsealed replacement accepted")
	}
	check(enableInitial(dir))
	if !bytes.Equal(measure(), sealed) {
		t.Fatal("independent digests do not agree")
	}
	check(os.Remove(file))
	makeFile(9)
	check(enableInitial(dir))
	if bytes.Equal(measure(), sealed) {
		t.Fatal("changed sealed image accepted")
	}
}

func TestFillRequiresImmutableParentAndSingleReceipt(t *testing.T) {
	if os.Getenv("CMOTION_TEST_VERITY") != "1" {
		t.Skip("requires the disposable verity scratch filesystem")
	}
	t.Run("pread", func(t *testing.T) { testFillReceipt(t, false) })
	t.Run("eager", func(t *testing.T) { testFillReceipt(t, true) })
}

func testFillReceipt(t *testing.T, eager bool) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	d := t.TempDir()
	parent := filepath.Join(d, "images", "parent", "parent")
	check(os.MkdirAll(parent, 0700))
	check(os.Mkdir(filepath.Join(d, "claimed"), 0700))
	pages := filepath.Join(parent, "pages-1.img")
	check(os.WriteFile(pages, nil, 0600))
	check(os.Truncate(pages, 132<<20))
	path := filepath.Join(d, "restore.log")
	line := "(00.325074)      1: Parallel local fill 134217728 bytes in 192 jobs across 4 workers\n"
	workers, copied := 4, 0
	if eager {
		line = "(00.325074)      1: Parallel local fill 134217728 bytes in 192 jobs across 8 workers, eager copy 134217728 bytes\n"
		workers, copied = 8, 128<<20
	}
	check(os.WriteFile(path, []byte(line), 0600))
	tk := ticket{Target: profile{UID: dstUID}, Transfer: cid, ParallelCRIU: cid, EagerCopy: eager}
	if confirmFill(d, cid, tk) == nil {
		t.Fatal("unsealed parent")
	}
	check(enableInitial(parent))
	check(os.WriteFile(path, []byte(line+line), 0600))
	if confirmFill(d, cid, tk) == nil {
		t.Fatal("multiple completions")
	}
	check(os.WriteFile(path, []byte(line), 0600))
	mismatch := tk
	mismatch.EagerCopy = !eager
	if confirmFill(d, cid, mismatch) == nil {
		t.Fatal("wrong loader mode")
	}
	check(confirmFill(d, cid, tk))
	if confirmFill(d, cid, tk) == nil {
		t.Fatal("receipt replay")
	}
	data, err := os.ReadFile(filepath.Join(d, "claimed", "fill.json"))
	check(err)
	var got struct {
		UID, ID, Tx, Binary              string
		Bytes, Jobs, Workers, EagerBytes int
	}
	check(json.Unmarshal(data, &got))
	if got.ID != cid || got.UID != dstUID || got.Tx != tk.Transfer || got.Binary != tk.ParallelCRIU || got.Bytes != 128<<20 ||
		got.Jobs != 192 || got.Workers != workers || got.EagerBytes != copied {
		t.Fatal("incorrect fill witness")
	}
	if bytes.Contains(data, []byte(`"eagerBytes"`)) != eager {
		t.Fatal("unexpected change to the receipt format")
	}
}
