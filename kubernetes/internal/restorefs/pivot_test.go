package restorefs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPivotEntry(t *testing.T) {
	proc := t.TempDir()
	task := filepath.Join(proc, "241")
	image := t.TempDir()
	if err := os.Mkdir(task, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(image, filepath.Join(task, "root")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(task, "cgroup"), []byte("0::/pods/expected\n"), 0600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(image, "tmp")
	reject := func(pid int, group string) {
		t.Helper()
		if err := check(proc, pid, group); err != ErrPivot {
			t.Fatalf("got %v", err)
		}
	}
	reject(241, "/pods/expected")
	if err := os.WriteFile(dir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	reject(241, "/pods/expected")
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), dir); err != nil {
		t.Fatal(err)
	}
	reject(241, "/pods/expected")
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0555); err != nil {
		t.Fatal(err)
	}
	if err := check(proc, 241, "/pods/expected"); err != nil {
		t.Fatal(err)
	}
	reject(1, "/pods/expected")
	reject(242, "/pods/expected")
	reject(241, "/pods/foreign")
	reject(241, "")
	info, err := os.Stat(dir)
	if err != nil || info.Mode().Perm()&0222 != 0 {
		t.Fatal("changed read-only mountpoint")
	}
}
