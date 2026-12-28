package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

var loopDevice = regexp.MustCompile(`^/dev/loop[0-9]+$`)

func (n *node) mountDir() string { return filepath.Join(n.data, "mount") }
func (n *node) image() string    { return filepath.Join(n.data, n.owner.Generation+".raw") }

func freeBytes(dir string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}

// The raw disk is private to this generation. We never format a supplied path.
// The fresh disk is published by rename only after mkfs and fsync succeed.
func (n *node) allocate(fresh bool) error {
	if n.w.Volume == nil {
		return nil
	}
	if err := os.MkdirAll(n.mountDir(), 0700); err != nil {
		return err
	}
	if info, err := os.Lstat(n.image()); err == nil {
		if fresh && info.Mode().IsRegular() && info.Size() == n.w.diskBytes() {
			return nil
		}
		return errors.New("disk already exists")
	} else if !os.IsNotExist(err) {
		return err
	}
	f, err := os.CreateTemp(n.data, ".new-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = f.Truncate(n.w.diskBytes()); err != nil {
		return err
	}
	if fresh {
		if _, err = run(2*time.Minute, "mkfs.ext4", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0", f.Name()); err != nil {
			return err
		}
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), n.image()); err != nil {
		return err
	}
	return syncDir(n.data)
}
func (n *node) mounted() (bool, error) {
	if n.w.Volume == nil {
		return false, nil
	}
	// findmnt --target returns the enclosing mount if the directory itself is
	// unmounted. A missing or different loop backing file must never be detached.
	if _, err := os.Stat(n.mountDir()); os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	out, err := run(5*time.Second, "findmnt", "-n", "-r", "-o", "TARGET,SOURCE", "-T", n.mountDir())
	if err != nil {
		return false, err
	}
	fields := strings.Fields(out)
	if len(fields) != 2 {
		return false, errors.New("unexpected mount table")
	}
	if fields[0] != n.mountDir() {
		return false, nil
	}
	if !loopDevice.MatchString(fields[1]) {
		return false, errors.New("mount occupied by another device")
	}
	path, err := os.ReadFile(filepath.Join("/sys/class/block", filepath.Base(fields[1]), "loop/backing_file"))
	if err != nil {
		return false, err
	}
	if strings.TrimSpace(string(path)) != n.image() {
		return false, errors.New("foreign disk is mounted")
	}
	return true, nil
}
func (n *node) mount() error {
	if n.w.Volume == nil {
		return nil
	}
	ok, err := n.mounted()
	if err != nil || ok {
		return err
	}
	info, err := os.Lstat(n.image())
	if err != nil || !info.Mode().IsRegular() || info.Size() != n.w.diskBytes() {
		return errors.New("missing or invalid volume")
	}
	if _, err := run(20*time.Second, "mount", "-t", "ext4", "-o", "loop,nodev,nosuid,noexec,noatime", n.image(), n.mountDir()); err != nil {
		return err
	}
	ok, err = n.mounted()
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("ext4 mount missing")
	}
	return nil
}
func (n *node) unmount() error {
	mounted, err := n.mounted()
	if err != nil || !mounted {
		return err
	}
	if _, err = run(30*time.Second, "umount", n.mountDir()); err != nil {
		return err
	}
	if ok, err := n.mounted(); err != nil || ok {
		return fmt.Errorf("volume still mounted or unverified: %v", err)
	}
	return nil
}
func (n *node) removeDisk(retire bool) error {
	if n.w.Volume == nil {
		return nil
	}
	if err := n.unmount(); err != nil {
		return err
	}
	// Retain the latest retired source for offline recovery, outside Docker.
	var err error
	if retire {
		err = os.Rename(n.image(), filepath.Join(n.data, "previous.raw"))
	} else {
		err = os.Remove(n.image())
	}
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDir(n.data)
}
