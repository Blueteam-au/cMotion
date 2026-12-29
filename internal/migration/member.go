package migration

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

func (n *node) memberKey() string {
	if n.h.Service == "" {
		return n.h.Name
	}
	return n.h.Name + "." + n.h.Service
}

func (n *node) slotSuffix() string {
	if n.member == nil {
		return ""
	}
	return "-" + strconv.Itoa(n.index)
}

func (n *node) runtime() string { return "c4-restore" + n.slotSuffix() }

func (h hello) transaction() hello {
	h.Service = ""
	return h
}

// The first member (or a single workload) holds the existing exclusive worker
// lock. Secondary streams are only opened under that session, and each holds
// its own lock. A crash may leave a reservation in ANY subset of the slots.
func (n *node) openSlot(dir string) error {
	slotDir := dir
	if n.index != 0 {
		slotDir = filepath.Join(dir, "member"+n.slotSuffix())
	}
	f, err := lock(slotDir)
	if err != nil {
		return err
	}
	n.lock = f
	n.journal = filepath.Join(slotDir, "active.json")
	if n.index == 0 {
		journals, err := filepath.Glob(filepath.Join(dir, "member-*", "active.json"))
		if err != nil {
			return err
		}
		for _, path := range journals {
			var rec hello
			if err := read(path, &rec); err != nil || rec.transaction() != n.h.transaction() {
				return errors.New("project member reserved by another transaction")
			}
		}
	} else {
		leader, err := os.Open(filepath.Join(dir, "lock"))
		if err != nil {
			return err
		}
		defer leader.Close()
		var session hello
		if err = syscall.Flock(int(leader.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) ||
			read(filepath.Join(dir, "session.json"), &session) != nil || session != n.h.transaction() {
			return errors.New("missing matching project leader")
		}
	}
	var rec hello
	err = read(n.journal, &rec)
	if err == nil {
		if rec != n.h {
			return errors.New("worker reserved by another transaction")
		}
		n.reserved = true
	} else if !os.IsNotExist(err) {
		return err
	}
	if n.index == 0 {
		return save(filepath.Join(dir, "session.json"), n.h.transaction())
	}
	return nil
}

func (n *node) initMember(w Workload, dir string) error {
	n.w, n.project = w, w.project
	switch {
	case w.project == nil:
		if n.h.Service != "" {
			return errors.New("unknown service")
		}
	case n.h.Source.Node != "" && !n.h.StageStopped:
		return errors.New("project requires stopped restore")
	default:
		for i, m := range w.project.members {
			if m.name == n.h.Service {
				n.index, n.member, n.w = i, &w.project.members[i], m.spec
				break
			}
		}
		if n.member == nil {
			return errors.New("missing or unknown Compose service")
		}
	}
	n.slot = "/run/c4-migrate/slot" + n.slotSuffix()
	n.data = filepath.Join(dir, "volumes", n.memberKey())
	if n.member != nil {
		for i := range n.member.mounts {
			m := &n.member.mounts[i]
			if i == 0 {
				n.mountSpec = m
				continue
			}
			child := &node{h: n.h, owner: n.owner, slot: n.slot, mountSpec: m, w: Workload{Volume: &m.volume},
				data: n.data + "." + strconv.Itoa(i), source: n.source}
			n.more = append(n.more, child)
		}
	}
	for _, d := range n.disks() {
		d.disk = diskCopy{path: d.image(), size: d.w.diskBytes(), tracked: trackingMode() != "full", selective: trackingMode() == "era", baselineRate: n.h.BaselineDiskMiBPS}
		d.disk.skipReadback = n.h.SkipReadback
	}
	return nil
}

func (n *node) disks() []*node {
	if n.w.Volume == nil {
		return nil
	}
	return append([]*node{n}, n.more...)
}

func (n *node) eachDisk(fn func(*node) error) error {
	disks := n.disks()
	return parallel(len(disks), func(i int) error {
		d := disks[i]
		if err := fn(d); err != nil {
			return fmt.Errorf("volume %s: %w", d.w.Volume.Target, err)
		}
		return nil
	})
}

func (n *node) mountAll() error {
	return n.eachDisk(func(d *node) error { return d.mount(n.mountLabel) })
}
func (n *node) unmountAll() error { return n.eachDisk((*node).unmount) }

func (n *node) verifyMounts(want bool) error {
	return n.eachDisk(func(d *node) error {
		mounted, err := d.mounted()
		if err != nil {
			return err
		}
		if mounted != want {
			return fmt.Errorf("expected mounted=%t", want)
		}
		return nil
	})
}

// Re-evaluate the aggregate before each pass. RAM includes retained images,
// per-service CRIU metadata, and on the destination the restored tasks too.
func (n *node) requirements() (staging, ram, disk int64) {
	staging = int64(n.w.MemoryMiB+128) * mib
	ram = int64(n.w.MemoryMiB) * mib
	disk = n.w.diskBytes()
	if n.project != nil {
		staging, ram, disk = 0, 0, n.project.diskBytes
		for _, m := range n.project.members {
			staging += int64(m.spec.MemoryMiB+128) * mib
			ram += int64(m.spec.MemoryMiB) * mib
		}
	}
	if n.source {
		ram = 0
	}
	return staging, staging + ram, disk
}
