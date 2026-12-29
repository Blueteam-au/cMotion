package migration

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

// Map only after a verified baseline. All later passes use this same
// unmounted device for writes and readback to keep block caches coherent.
func (n *node) prepareDevice() error {
	if !n.disk.selective {
		return nil
	}
	if n.source || n.disk.verified == nil {
		return errors.New("cannot prepare an unverified destination")
	}
	if mounted, err := n.mounted(); err != nil || mounted {
		return errors.New("destination already mounted or unverified")
	}
	if err := n.mapDisk(); err != nil {
		return err
	}
	info, err := os.Stat(n.device())
	if err != nil || info.Mode()&os.ModeType != os.ModeDevice {
		return errors.New("expected a mapped block device")
	}
	n.preparedDevice = info
	return nil
}

func (n *node) checkDevice() error {
	if !n.disk.selective {
		return nil
	}
	if n.preparedDevice == nil || n.source {
		return errors.New("missing prepared device")
	}
	if ok, err := n.mapped(); err != nil || !ok {
		return errors.New("staged device mapping changed")
	}
	if mounted, err := n.mounted(); err != nil || mounted {
		return errors.New("destination mounted before transfer")
	}
	info, err := os.Stat(n.device())
	if err != nil || !os.SameFile(info, n.preparedDevice) {
		return errors.New("staged device was replaced")
	}
	return nil
}

func (n *node) receiveDevice(final bool, in *bufio.Reader) error {
	if err := n.checkDevice(); err != nil {
		return err
	}
	f, err := os.OpenFile(n.device(), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !os.SameFile(info, n.preparedDevice) {
		return errors.New("staged device was replaced")
	}
	return n.disk.receiveOn(final, in, f)
}

var loopDevice = regexp.MustCompile(`^/dev/loop[0-9]+$`)

func (n *node) mountDir() string {
	if n.mountSpec != nil && n.mountSpec.kind == "bind" {
		return n.mountSpec.source
	}
	return filepath.Join(n.data, "mount")
}
func (n *node) image() string { return filepath.Join(n.data, n.owner.Generation+".raw") }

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
	if err := checkDirectory(n.mountDir(), false); err != nil {
		return err
	}
	if err := os.MkdirAll(n.data, 0700); err != nil {
		return err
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
	if err := checkDirectory(n.mountDir(), false); err != nil {
		return false, err
	}
	// findmnt --target returns the enclosing mount if the directory itself is
	// unmounted. A missing or different loop backing file must never be detached.
	if _, err := os.Stat(n.mountDir()); os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if sharesParentMount(n.mountDir()) {
		return false, nil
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
	if loopDevice.MatchString(fields[1]) {
		if err := loopBacking(fields[1], n.image()); err != nil {
			return false, err
		}
		return true, nil
	}
	source, e1 := os.Stat(fields[1])
	expected, e2 := os.Stat(n.device())
	if e1 != nil || e2 != nil || !os.SameFile(source, expected) {
		return false, errors.New("mount occupied by another device")
	}
	ok, err := n.mapped()
	if err != nil || !ok {
		return false, errors.New("unverified dm-era mapping")
	}
	return true, nil
}

// Accept only matching private Docker MCS categories. The mount label is
// quoted inside a comma-delimited option, and both labels enter CRIU's config.
var privateMCS = regexp.MustCompile(`^system_u:system_r:container_t:(s0:c[0-9]+,c[0-9]+)$`)

func checkSELinuxLabels(process, mount string) error {
	if process == "" && mount == "" {
		return nil
	}
	m := privateMCS.FindStringSubmatch(process)
	if m == nil || mount != "system_u:object_r:container_file_t:"+m[1] {
		return errors.New("expected matching private SELinux process and mount labels from Docker")
	}
	return nil
}

func (n *node) mount(mountLabel string) error {
	if n.w.Volume == nil {
		return nil
	}
	if err := n.mountDisk(mountLabel); err != nil {
		return err
	}
	if mountLabel != "" {
		got, err := run(5*time.Second, "stat", "-c", "%C", "--", n.mountDir())
		if err != nil || got != mountLabel {
			return errors.New("volume does not have the Docker SELinux mount label")
		}
	}
	return nil
}

func (n *node) mountDisk(mountLabel string) error {
	ok, err := n.mounted()
	if err != nil || ok {
		return err
	}
	if err := checkDirectory(n.mountDir(), true); err != nil {
		return err
	}
	info, err := os.Lstat(n.image())
	if err != nil || !info.Mode().IsRegular() || info.Size() != n.w.diskBytes() {
		return errors.New("missing or invalid volume")
	}
	options, device := "nodev,nosuid,noexec,noatime,nodiscard", n.image()
	if mountLabel != "" {
		options += `,context="` + mountLabel + `"`
	}
	if trackingMode() != "full" {
		if err = n.mapDisk(); err != nil {
			return err
		}
		device = n.device()
	} else {
		if ok, err := n.mapped(); err != nil || ok {
			return errors.New("existing mapping must be retired before switching tracking mode")
		}
		options = "loop," + options
	}
	if _, err := run(20*time.Second, "mount", "-t", "ext4", "-o", options, device, n.mountDir()); err != nil {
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
	if err := n.dropNamed(); err != nil {
		return err
	}
	if err := n.unmount(); err != nil {
		return err
	}
	if err := n.unmapDisk(); err != nil {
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
	if err = syncDir(n.data); os.IsNotExist(err) && !retire {
		return nil
	}
	return err
}
