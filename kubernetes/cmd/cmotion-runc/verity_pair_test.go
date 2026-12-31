//go:build cmotion_pair && linux && (amd64 || arm64)

package main

import (
	"bytes"
	"crypto/sha256"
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
