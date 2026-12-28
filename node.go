package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type node struct {
	h                   hello
	owner               Owner
	w                   Workload
	ip                  string
	source              bool
	lock                *os.File
	data, slot, journal string
	reserved            bool
	disk                diskCopy
	diskReady           bool
	round               int
	memoryReady         bool
}

func newNode(c Config, base string, h hello) (*node, error) {
	w, ok := c.Workloads[h.Name]
	if !ok || h.Version != version || !safeID.MatchString(h.ID) || h.Target.Generation != h.ID || h.Target.Fingerprint != c.fingerprint(h.Name) {
		return nil, errors.New("invalid transaction or configuration mismatch")
	}
	if _, ok = c.Nodes[h.Target.Node]; !ok {
		return nil, errors.New("unknown target")
	}
	if h.Source.Node != "" {
		if _, ok := c.Nodes[h.Source.Node]; !ok || h.Source.Node == h.Target.Node || !safeID.MatchString(h.Source.Generation) || h.Source.Generation == h.ID || h.Source.Fingerprint != h.Target.Fingerprint {
			return nil, errors.New("invalid source")
		}
	}
	source := h.Source.Node == c.Node
	if !source && h.Target.Node != c.Node {
		return nil, errors.New("wrong node")
	}
	owner := h.Target
	if source {
		owner = h.Source
	}
	dir := filepath.Join(base, "worker")
	f, err := lock(dir)
	if err != nil {
		return nil, err
	}
	n := &node{h: h, owner: owner, w: w, ip: c.Nodes[c.Node].Address, source: source, lock: f,
		data: filepath.Join(dir, "volumes", h.Name), slot: "/run/c4-migrate/slot", journal: filepath.Join(dir, "active.json")}
	n.disk = diskCopy{path: n.image(), size: w.diskBytes()}
	var rec hello
	err = read(n.journal, &rec)
	if err == nil {
		if rec != h {
			f.Close()
			return nil, errors.New("worker reserved by another transaction")
		}
		n.reserved = true
	} else if !os.IsNotExist(err) {
		f.Close()
		return nil, err
	}
	return n, nil
}

func (n *node) check() (Reply, error) {
	if n.reserved {
		return Reply{}, errors.New("operation already active")
	}
	if _, err := os.Lstat(n.slot); !os.IsNotExist(err) {
		return Reply{}, errors.New("staging directory is not empty")
	}
	before := int64(n.w.MemoryMiB+128) * mib
	space, err := freeBytes(filepath.Dir(n.slot))
	if err != nil || space < before {
		return Reply{}, errors.New("insufficient staging capacity")
	}
	if !n.source {
		before += int64(n.w.MemoryMiB) * mib
		if n.w.Volume != nil {
			space, err := freeBytes(filepath.Dir(n.journal))
			if err != nil || space < n.w.diskBytes()+256*mib {
				return Reply{}, errors.New("insufficient volume space")
			}
		}
	}
	mem, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return Reply{}, err
	}
	var kb int64
	for _, ln := range strings.Split(string(mem), "\n") {
		if strings.HasPrefix(ln, "MemAvailable:") {
			fmt.Sscanf(ln, "MemAvailable: %d", &kb)
		}
	}
	if kb*1024 < before+256*mib {
		return Reply{}, errors.New("insufficient available RAM for workload and staging")
	}
	app, err := n.find("app")
	if err != nil {
		return Reply{}, err
	}
	net, err := n.find("net")
	if err != nil {
		return Reply{}, err
	}
	mounted, err := n.mounted()
	if err != nil {
		return Reply{}, err
	}
	if n.source {
		if !app.live() {
			return Reply{}, errors.New("source is not running")
		}
		if err = n.validateApp(app, net); err != nil {
			return Reply{}, err
		}
		if n.w.Volume != nil && !mounted {
			return Reply{}, errors.New("source volume absent")
		}
		if _, err = n.probe(); err != nil {
			return Reply{}, err
		}
	} else if app != nil || net != nil || mounted {
		return Reply{}, errors.New("destination not empty")
	}
	fp, err := n.compatibility()
	return Reply{Compatibility: fp}, err
}
func (n *node) reserve() error {
	if n.reserved {
		return nil
	}
	if _, err := os.Lstat(n.slot); !os.IsNotExist(err) {
		return errors.New("staging area occupied")
	}
	if err := save(n.journal, n.h); err != nil {
		return err
	}
	n.reserved = true
	return os.Mkdir(n.slot, 0700)
}
func (n *node) release() error {
	if !n.reserved {
		return nil
	}
	if err := os.RemoveAll(n.slot); err != nil {
		return err
	}
	if err := os.Remove(n.journal); err != nil {
		return err
	}
	n.reserved = false
	return syncDir(filepath.Dir(n.journal))
}
func (n *node) handle(r Request) (Reply, error) {
	if r.Op == "check" {
		return n.check()
	}
	if r.Op == "probe" {
		d, err := n.probe()
		return Reply{Digest: d}, err
	}
	if r.Op == "release" {
		return Reply{}, n.release()
	}
	if n.source {
		return Reply{}, n.sender(r)
	}
	return Reply{}, n.receiver(r)
}
func (n *node) receiver(r Request) error {
	switch r.Op {
	case "bootstrap":
		if n.h.Source.Node != "" {
			return errors.New("invalid bootstrap")
		}
		if err := n.reserve(); err != nil {
			return err
		}
		if err := n.allocate(true); err != nil {
			return err
		}
		if err := n.mount(); err != nil {
			return err
		}
		if err := n.containers(false); err != nil {
			return err
		}
		return n.launch()
	case "prepare":
		if n.h.Source.Node == "" || n.reserved {
			return errors.New("invalid prepare")
		}
		if err := n.reserve(); err != nil {
			return err
		}
		if err := n.allocate(false); err != nil {
			return err
		}
		return n.containers(true)
	case "restore":
		if !n.reserved || !n.memoryReady || (n.w.Volume != nil && !n.diskReady) {
			return errors.New("transfer not verified")
		}
		if err := n.mount(); err != nil {
			return err
		}
		return n.launch()
	case "discard":
		if !n.reserved {
			i, err := n.find("app")
			if err != nil {
				return err
			}
			if i != nil {
				return errors.New("cannot fence unreserved target")
			}
			return nil
		}
		if err := n.removeContainers(true); err != nil {
			return err
		}
		if err := n.removeDisk(false); err != nil {
			return err
		}
		return n.release()
	}
	return errors.New("unsupported receiver operation")
}

func (n *node) memoryDir(i int) string {
	if n.source {
		if i == n.w.passes() {
			return filepath.Join(n.slot, "fin")
		}
		return filepath.Join(n.slot, "pre"+strconv.Itoa(i))
	}
	dir := filepath.Join(n.slot, "fin")
	for ; i < n.w.passes(); i++ {
		dir = filepath.Join(dir, "parent")
	}
	return dir
}
func (n *node) checkpoint(round int, final bool) error {
	if round != n.round || round < 0 || round > n.w.passes() || final != (round == n.w.passes()) {
		return errors.New("out of order checkpoint")
	}
	app, err := n.find("app")
	if err != nil {
		return err
	}
	if !app.live() {
		return errors.New("source no longer running")
	}
	dir := n.memoryDir(round)
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	args := []string{"--root", "/run/docker/runtime-runc/moby", "checkpoint", "--image-path", dir}
	if !final {
		args = append(args, "--pre-dump")
	}
	if round > 0 {
		args = append(args, "--parent-path", "../pre"+strconv.Itoa(round-1))
	}
	if _, err = run(90*time.Second, "runc", append(args, app.ID)...); err != nil {
		return err
	}
	if !final {
		return nil
	}
	if err = save(filepath.Join(n.slot, "frozen"), n.h.ID); err != nil {
		return err
	}
	for i := 0; i < 50; i++ {
		app, err = n.find("app")
		if err != nil {
			return err
		}
		if app.stopped() {
			return n.unmount()
		}
		time.Sleep(20 * time.Millisecond)
	}
	return errors.New("source failed to exit")
}
func (n *node) fenced() error {
	app, err := n.find("app")
	if err != nil {
		return err
	}
	if !app.stopped() {
		return errors.New("source exit not confirmed")
	}
	ok, err := n.mounted()
	if err != nil {
		return err
	}
	if ok {
		return errors.New("source disk remains mounted")
	}
	return nil
}

func (n *node) sender(r Request) error {
	switch r.Op {
	case "reserve":
		return n.reserve()
	case "resume":
		return n.resume()
	case "retire":
		if !n.reserved {
			return nil
		}
		if err := n.removeContainers(false); err != nil {
			return err
		}
		if err := n.removeDisk(true); err != nil {
			return err
		}
		return n.release()
	}
	if !n.reserved {
		return errors.New("missing reservation")
	}
	switch r.Op {
	case "predump":
		return n.checkpoint(r.Round, false)
	case "stop":
		return n.checkpoint(n.w.passes(), true)
	case "fenced":
		return n.fenced()
	}
	return errors.New("unsupported sender operation")
}
func (n *node) resume() error {
	app, err := n.find("app")
	if err != nil {
		return err
	}
	if app.live() {
		return nil
	}
	var id string
	if !n.reserved || read(filepath.Join(n.slot, "frozen"), &id) != nil || id != n.h.ID {
		return errors.New("no confirmed source checkpoint, refusing a cold restart")
	}
	// CRIU locked the old network namespace. Restore into a fresh holder.
	if err := n.removeContainers(false); err != nil {
		return err
	}
	if err := n.mount(); err != nil {
		return err
	}
	if err := n.containers(true); err != nil {
		return err
	}
	return n.launch()
}

func (n *node) allowStream(r Request) error {
	if !n.reserved || n.source != (r.Op == "send") {
		return errors.New("invalid transfer direction")
	}
	if r.Layer == "disk" {
		if n.w.Volume == nil || n.diskReady || r.Final != (n.disk.sums != nil) {
			return errors.New("unexpected disk pass")
		}
	} else if r.Layer == "memory" {
		if n.memoryReady || r.Round != n.round || r.Round > n.w.passes() || r.Final != (r.Round == n.w.passes()) {
			return errors.New("unexpected memory pass")
		}
	} else {
		return errors.New("unknown stream type")
	}
	if r.Final && n.source {
		return n.fenced()
	}
	return nil
}
func (n *node) stream(r Request, in *bufio.Reader, out io.Writer) error {
	var err error
	if r.Layer == "disk" {
		if n.source {
			err = n.disk.send(r.Final, out)
		} else {
			err = n.disk.receive(r.Final, in)
		}
		n.diskReady = err == nil && r.Final
		return err
	}
	dir := n.memoryDir(r.Round)
	if n.source {
		err = sendImages(dir, out)
	} else {
		err = recvImages(dir, in, int64(n.w.MemoryMiB+128)*mib)
	}
	if err == nil {
		n.round++
		n.memoryReady = r.Final
	}
	return err
}
