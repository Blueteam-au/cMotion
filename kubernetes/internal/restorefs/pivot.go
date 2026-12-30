// Package restorefs checks prerequisites for a CRIU restore on an immutable root.
package restorefs

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ErrPivot deliberately reveals no host path, symlink target or workload data.
var ErrPivot = errors.New("cannot verify a real /tmp directory for CRIU pivot_root on a read-only container root")

// CheckPivot accepts an independently identified task and full cgroup v2 leaf.
// CRIU uses tmp as the put_old directory during pivot_root. If missing, it
// tries to make a temporary directory on the immutable root and fails with
// EROFS. Check only the directory entry, never read its contents or modify it.
func CheckPivot(pid int, group string) error {
	return check("/proc", pid, group)
}

func check(proc string, pid int, group string) error {
	if pid < 2 || group == "" || group[0] != '/' || group == "/" {
		return ErrPivot
	}
	dir := filepath.Join(proc, strconv.Itoa(pid))
	task, err := os.OpenRoot(dir)
	if err != nil {
		return ErrPivot
	}
	defer task.Close()
	inGroup := func() bool {
		b, err := task.ReadFile("cgroup")
		return err == nil && strings.TrimSpace(string(b)) == "0::"+group
	}
	original, err := task.Stat(".")
	if err != nil || !inGroup() {
		return ErrPivot
	}

	// /proc/PID/root is a kernel-provided reference into the task's
	// mount namespace. Lstat refuses tmp symlinks without resolving them.
	entry, err := os.Lstat(filepath.Join(dir, "root", "tmp"))
	if err != nil || !entry.IsDir() {
		return ErrPivot
	}
	current, err := os.Stat(dir)
	if err != nil || !os.SameFile(original, current) || !inGroup() {
		return ErrPivot
	}
	return nil
}
