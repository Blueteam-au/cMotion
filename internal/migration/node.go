package migration

import (
	"bufio"
	"context"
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
	hugeMiB             int
	pagesPrepared       bool
	project             *projectPlan
	member              *member
	mountSpec           *projectMount
	mountLabel          string
	preparedDevice      os.FileInfo
	index, diskIndex    int
	more                []*node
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
	diskRound           int
	epoch, nextEpoch    uint64
	admitted            bool
	memoryReady         bool
	coldBoot            bool
	stagedID            string
	checkpointedID      string
}

func validGeneration(h hello) bool {
	if h.BaselineDiskMiBPS < 0 || h.BaselineDiskMiBPS > maxBaselineRate {
		return false
	}
	if h.CompressLiveMemory && (!h.CompressFinalMemory || h.StageStopped) {
		return false
	}
	if (h.StageStopped || h.CompressFinalMemory) && (h.Cold || h.Source.Node == "") {
		return false
	}
	if h.Cold {
		return h.Source == (Owner{}) && safeID.MatchString(h.Target.Generation) && h.Target.Generation != h.ID
	}
	return h.Target.Generation == h.ID
}

func newNode(c Config, base string, h hello) (*node, error) {
	w, ok := c.Workloads[h.Name]
	if !ok || h.Version != workerProtocol || !safeID.MatchString(h.ID) || !validGeneration(h) || h.Target.Fingerprint != c.fingerprint(h.Name) {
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
	n := &node{h: h, owner: owner, ip: c.Nodes[c.Node].Address, source: source}
	if err := n.initMember(w, dir); err != nil {
		return nil, err
	}
	n.hugeMiB = c.Migration.HugePageMiB[n.memberKey()]
	if err := n.openSlot(dir); err != nil {
		if n.lock != nil {
			n.lock.Close()
		}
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
	if n.h.Cold {
		if _, err := n.checkStopped(); err != nil {
			return Reply{}, err
		}
		return Reply{}, nil
	}
	if err := n.capacity(true); err != nil {
		return Reply{}, err
	}
	if n.project != nil && n.index == 0 {
		if err := n.network(false); err != nil {
			return Reply{}, err
		}
	}
	if err := n.checkTopology(); err != nil {
		return Reply{}, err
	}
	fp, err := n.compatibility()
	return Reply{Compatibility: fp}, err
}

// Pre-dumps consume tmpfs and RAM. Repeat the check with the real dirty
// footprint immediately before holding ingress. Budget a full final pass.
func (n *node) capacity(initial bool) error {
	staging, before, disk := n.requirements()
	space, err := freeBytes(filepath.Dir(n.slot))
	if err != nil {
		return err
	}
	if space < staging {
		return fmt.Errorf("insufficient staging capacity: %d MiB free, %d MiB required", space/mib, staging/mib)
	}
	if !n.source && initial && disk > 0 {
		space, err := freeBytes(filepath.Dir(n.journal))
		if err != nil || space < disk+256*mib {
			return errors.New("insufficient volume space")
		}
	}
	mem, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return err
	}
	var kb int64
	for _, ln := range strings.Split(string(mem), "\n") {
		if strings.HasPrefix(ln, "MemAvailable:") {
			fmt.Sscanf(ln, "MemAvailable: %d", &kb)
		}
	}
	if kb*1024 < before+256*mib {
		return fmt.Errorf("insufficient available RAM for workload and staging: %d MiB available, %d MiB required", kb/1024, before/mib+256)
	}
	return nil
}
func (n *node) checkTopology() error {
	if n.source {
		return n.health(true)
	}
	app, err := n.find("app")
	if err != nil {
		return err
	}
	net, err := n.find("net")
	if err != nil {
		return err
	}
	if app != nil || net != nil {
		return errors.New("destination not empty")
	}
	if err := n.verifyMounts(false); err != nil {
		return err
	}
	return n.eachDisk(func(d *node) error {
		paths, err := filepath.Glob(filepath.Join(d.data, "*.raw"))
		if err != nil {
			return err
		}
		for _, p := range paths {
			if n.h.Source.Node == "" || filepath.Base(p) != "previous.raw" {
				return errors.New("unreconciled persistent disk on target")
			}
		}
		return d.checkVacant()
	})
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
	if err := os.Mkdir(n.slot, 0700); err != nil {
		return err
	}
	if err := os.Mkdir(n.work(""), 0700); err != nil {
		return err
	}
	return n.writeRuntimeConfig(nil)
}

func (n *node) writeRuntimeConfig(restore *instance) error {
	// Previously restored tasks can be sources. Do not apply leave-stopped
	// during rollback. Read-mode pre-dumps shorten large process freezes.
	var conf string
	if n.h.StageStopped && !n.source {
		conf = "leave-stopped\n"
	} else if n.source && n.member != nil {
		conf = "pre-dump-mode read\n"
	}
	if restore != nil {
		if err := checkSELinuxLabels(restore.ProcessLabel, restore.MountLabel); err != nil {
			return err
		}
		if restore.ProcessLabel != "" {
			conf += "lsm-profile selinux:" + restore.ProcessLabel + "\nlsm-mount-context " + restore.MountLabel + "\n"
		}
	}
	return os.WriteFile(n.work("runc.conf"), []byte(conf), 0600)
}
func (n *node) release() error {
	if !n.reserved {
		return nil
	}
	if err := n.finishPages(false); err != nil {
		return err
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
	if r.Op == "network" {
		if n.member == nil || n.index != 0 {
			return Reply{}, errors.New("expected project leader")
		}
		return Reply{}, n.network(true)
	}
	if r.Op == "ready" {
		if !n.reserved || n.admitted || n.round != r.Round || n.round < 2 || n.round > maxLiveRounds ||
			n.w.Volume != nil && (n.diskRound != n.round || n.diskIndex != 0 || n.disk.sums == nil) {
			return Reply{}, errors.New("incomplete pre-copy")
		}
		if err := n.capacity(false); err != nil {
			return Reply{}, err
		}
		app, err := n.find("app")
		if err != nil {
			return Reply{}, err
		}
		net, err := n.find("net")
		if err != nil {
			return Reply{}, err
		}
		if err = n.validateApp(app, net); err != nil {
			return Reply{}, err
		}
		if n.source && !app.live() || !n.source && (app.State.Status != "created" || app.HostConfig.Runtime != n.runtime()) {
			return Reply{}, errors.New("unexpected task state before cutover")
		}
		if n.source {
			if n.h.StageStopped {
				if err := n.singleProcess(app); err != nil {
					return Reply{}, err
				}
			}
			// Let the backend process work queued during pre-dump before
			// asking ingress to hold. A slow or unhealthy source must stay live.
			t := time.Now()
			if _, err = n.probe(); err != nil {
				return Reply{}, err
			}
			if time.Since(t) > 500*time.Millisecond {
				return Reply{}, errors.New("source backlogged after pre-copy")
			}
		}
		if !n.source {
			if err := n.eachDisk((*node).checkDevice); err != nil {
				return Reply{}, err
			}
		}
		n.admitted = true
		return Reply{}, nil
	}
	if r.Op == "check-restart" {
		_, err := n.checkStopped()
		return Reply{}, err
	}
	if r.Op == "restart-owner" {
		return Reply{}, n.restart()
	}
	if r.Op == "health" {
		return Reply{}, n.health(false)
	}
	if r.Op == "check" {
		rep, err := n.check()
		if size := r.HugePageMiB[n.memberKey()]; err == nil && size != 0 {
			_, err = n.hugePages(size, false)
		}
		return rep, err
	}
	if r.Op == "probe" {
		d, err := n.probe()
		return Reply{Digest: d}, err
	}
	if r.Op == "release" {
		return Reply{}, n.release()
	}
	if n.source {
		if r.Op == "prepare-pages" {
			key := n.memberKey()
			if r.HugePageMiB[key] == 0 {
				return Reply{}, nil
			}
			trace, err := n.hugePages(r.HugePageMiB[key], true)
			return Reply{HugePages: map[string]HugePageTrace{key: trace}}, err
		}
		if r.Op == "stop" && n.reserved {
			var trace StopTrace
			err := n.checkpoint(r.Round, &trace)
			return Reply{Stops: map[string]StopTrace{n.memberKey(): trace}}, err
		}
		return Reply{}, n.sender(r)
	}
	return Reply{}, n.receiver(r)
}
func (n *node) checkStopped() (*instance, error) {
	i, err := n.find("app")
	if err != nil {
		return nil, err
	}
	if i == nil && n.w.Volume == nil && !n.reserved {
		return nil, errors.New("no managed task to restart")
	}
	if i != nil && !i.stopped() && i.State.Status != "created" {
		return nil, errors.New("cold-start requires an exited owner")
	}
	if err := n.eachDisk(func(d *node) error {
		info, err := os.Lstat(d.image())
		if err != nil || !info.Mode().IsRegular() || info.Size() != d.w.diskBytes() {
			return errors.New("original volume missing, refusing to initialize a replacement")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return i, nil
}
func (n *node) restart() error {
	n.coldBoot = true
	if n.reserved {
		app, err := n.find("app")
		if err != nil {
			return err
		}
		if app.live() {
			return n.health(false)
		}
	}
	if _, err := n.checkStopped(); err != nil {
		return err
	}
	if err := n.reserve(); err != nil {
		return err
	}
	if err := n.finishPages(true); err != nil {
		return err
	}
	if err := n.removeContainers(false); err != nil {
		return err
	}
	if err := n.prepareReplacement(false); err != nil {
		return err
	}
	return n.launch()
}

// Only called after the previous task has been removed. A failed start can
// leave the right disk mounted with the previous task's private categories.
func (n *node) prepareReplacement(restore bool) error {
	if err := n.containers(restore); err != nil {
		return err
	}
	if n.mountLabel != "" {
		if err := n.unmountAll(); err != nil {
			return err
		}
	}
	return n.mountAll()
}

func (n *node) receiver(r Request) error {
	if r.Op == "cancel-start" && n.h.Cold {
		return n.cancelStart()
	}
	if r.Op == "prepare-update" && n.h.Cold && !n.reserved {
		return n.prepareUpdate()
	}
	if r.Op == "shutdown" && n.h.Cold {
		return n.shutdown(r.Signal)
	}
	if r.Op == "restart" && n.h.Cold {
		return n.restart()
	}
	if n.h.Cold {
		return errors.New("invalid cold-start operation")
	}
	switch r.Op {
	case "bootstrap":
		if n.h.Source.Node != "" {
			return errors.New("invalid bootstrap")
		}
		if err := n.reserve(); err != nil {
			return err
		}
		if err := n.eachDisk(func(d *node) error { return d.allocate(true) }); err != nil {
			return err
		}
		if err := n.containers(false); err != nil {
			return err
		}
		if err := n.mountAll(); err != nil {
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
		if err := n.eachDisk(func(d *node) error { return d.allocate(false) }); err != nil {
			return err
		}
		return n.containers(true)
	case "restore":
		if !n.reserved || !n.memoryReady || (n.w.Volume != nil && !n.diskReady) {
			return errors.New("transfer not verified")
		}
		if err := n.verifyMounts(true); err != nil {
			return err
		}
		if err := n.launch(); err != nil {
			return err
		}
		if n.h.StageStopped {
			app, err := n.stoppedTarget()
			if err != nil {
				return err
			}
			n.stagedID = app.ID
		}
		return nil
	case "resume-target":
		return n.resumeTarget()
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
		if err := n.finishPages(true); err != nil {
			return err
		}
		if err := n.eachDisk(func(d *node) error { return d.removeDisk(false) }); err != nil {
			return err
		}
		if r.DeferRelease && n.project != nil {
			return nil
		}
		return n.release()
	}
	return errors.New("unsupported receiver operation")
}

func validStopSignal(signal string) bool {
	return signal == "" || signal == "SIGTERM" || signal == "SIGINT"
}

// Stop the managed generation without overwriting its data or forcing
// the app to exit. Recover can safely retry an interrupted stop.
func (n *node) shutdown(signal string) error {
	if !validStopSignal(signal) {
		return errors.New("invalid shutdown signal")
	}
	if err := n.reserve(); err != nil {
		return err
	}
	for _, kind := range []string{"app", "net"} {
		i, err := n.find(kind)
		if err != nil {
			return err
		}
		if i.live() {
			// Docker 26 calls this --time and newer versions use --timeout.
			args := []string{"stop", "-t", "-1"}
			if kind == "net" {
				// The idle holder contains only sleep, which may ignore SIGTERM as PID 1.
				args = []string{"stop", "-t", "1"}
			} else if signal != "" {
				args = append(args, "--signal", signal)
			}
			if _, err = docker(append(args, i.ID)...); err != nil {
				return err
			}
			i, err = n.find(kind)
			if err != nil {
				return err
			}
		}
		if !i.stopped() {
			return fmt.Errorf("could not confirm exit of %s", kind)
		}
	}
	if err := n.unmountAll(); err != nil {
		return err
	}
	if err := n.eachDisk((*node).unmapDisk); err != nil {
		return err
	}
	return n.fenced()
}

func (n *node) memoryDir(i int, final bool) string {
	if final {
		return filepath.Join(n.slot, "fin")
	}
	return filepath.Join(n.slot, "pre"+strconv.Itoa(i))
}
func (n *node) checkpoint(round int, trace *StopTrace) error {
	final := trace != nil
	start := time.Now()
	if round != n.round || round < 0 || round > maxLiveRounds || final != n.admitted ||
		!final && (round == maxLiveRounds || n.w.Volume != nil && n.diskRound != round+1) {
		return errors.New("out of order checkpoint")
	}
	if !final {
		if err := n.capacity(false); err != nil {
			return err
		}
	}
	app, err := n.find("app")
	if err != nil {
		return err
	}
	if !app.live() {
		return errors.New("source no longer running")
	}
	dir := n.memoryDir(round, final)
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
	var wake <-chan struct{}
	if final {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		wake = dockerExit(ctx, engine, app.ID)
		exit := observeExit(ctx, app.State.Pid)
		defer func() {
			select {
			case at := <-exit:
				offset := ms(at.Sub(start))
				trace.ExitMS = &offset
			default:
			}
		}()
	}
	if _, err = run(90*time.Second, "runc", append(args, app.ID)...); err != nil {
		return err
	}
	if !final {
		// The pre-dump itself can exhaust the space reserved for the final
		// pass. Stop here before relaying an unusable layer. The controller
		// waits for every member's result before starting the memory stream.
		return n.capacity(false)
	}
	trace.DumpMS = ms(time.Since(start))
	if err = save(filepath.Join(n.slot, "frozen"), n.h.ID); err != nil {
		return err
	}
	err = trace.confirm(start, app.ID, wake, func(ctx context.Context) (*instance, error) {
		return n.findContext(ctx, "app")
	}, n.unmountAll)
	if err == nil {
		n.checkpointedID = app.ID
	}
	return err
}
func (n *node) fenced() error { return n.confirmFence(false) }

func (n *node) confirmFence(allowRetired bool) error {
	app, err := n.find("app")
	if err != nil {
		return err
	}
	// Retirement may already have removed the app and reservation when
	// recovering a committed target. A live cutover always needs proof of exit.
	if !(n.reserved && app.stopped()) && !(allowRetired && app == nil) {
		return errors.New("source exit not confirmed")
	}
	if n.admitted && (app == nil || n.checkpointedID == "" || app.ID != n.checkpointedID) {
		return errors.New("checkpointed source identity not confirmed")
	}
	return n.verifyMounts(false)
}

func (n *node) sender(r Request) error {
	switch r.Op {
	case "reserve":
		return n.reserve()
	case "resume":
		return n.resume()
	case "fenced-or-retired":
		return n.confirmFence(true)
	case "retire":
		if !n.reserved {
			return nil
		}
		if err := n.removeContainers(false); err != nil {
			return err
		}
		if err := n.eachDisk(func(d *node) error { return d.removeDisk(true) }); err != nil {
			return err
		}
		return n.release()
	}
	if !n.reserved {
		return errors.New("missing reservation")
	}
	switch r.Op {
	case "predump":
		return n.checkpoint(r.Round, nil)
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
	if err := n.excludeOldFlows(); err != nil {
		return err
	}
	if err := n.removeContainers(false); err != nil {
		return err
	}
	// Only a confirmed absent source can abandon a previous failed
	// restore. A live source above keeps its handler until release.
	if n.member != nil {
		if err := n.resetRollbackPages(); err != nil {
			return err
		}
	}
	if err := n.prepareReplacement(true); err != nil {
		return err
	}
	if n.member != nil {
		if err := n.startPages(); err != nil {
			return err
		}
	}
	return n.launch()
}

func (n *node) allowStream(r Request) error {
	if !n.reserved || n.source != (r.Op == "send") || n.h.Cold || n.h.Source.Node == "" {
		return errors.New("invalid transfer direction")
	}
	if n.memoryReady || r.Round != n.round || r.Round > maxLiveRounds || !r.Final && r.Round == maxLiveRounds || r.Final != n.admitted {
		return errors.New("unexpected transfer round")
	}
	if r.Layer == "disk" {
		if r.Mount != n.diskIndex || r.Mount >= len(n.disks()) || n.diskReady || r.Round != n.diskRound || r.Final && n.disks()[r.Mount].disk.sums == nil {
			return errors.New("unexpected disk pass")
		}
	} else if r.Layer == "memory" {
		if r.Mount != 0 || n.w.Volume != nil && (n.diskRound != r.Round+1 || n.diskReady != r.Final) {
			return errors.New("unexpected memory pass")
		}
		if !r.Final && !n.source {
			return n.capacity(false)
		}
	} else {
		return errors.New("unknown stream type")
	}
	if r.Final && n.source {
		return n.fenced()
	}
	return nil
}

// allowStream has confirmed the stopped source, all unmounts and mount
// order. Snapshot independent change trackers together on the first
// final request. Live passes must still sample each disk at its own send.
func (n *node) trackDisks(r Request, track func(*node) error) error {
	if !r.Final {
		return track(n.disks()[r.Mount])
	}
	if r.Mount != 0 {
		return nil
	}
	return n.eachDisk(track)
}

func (n *node) stream(r Request, in *bufio.Reader, out io.Writer) error {
	var err error
	if r.Layer == "disk" {
		disks := n.disks()
		d := disks[r.Mount]
		if n.source {
			if trackingMode() != "full" {
				if err := n.trackDisks(r, func(d *node) error { return d.trackPass(r.Final) }); err != nil {
					return err
				}
			}
			err = d.disk.send(r.Final, out)
			d.finishEpoch(err)
		} else if (r.Final || r.Round > 0) && d.disk.selective {
			err = d.receiveDevice(r.Final, in)
		} else {
			err = d.disk.receive(r.Final, in)
		}
		if err == nil {
			n.diskIndex++
			if n.diskIndex == len(disks) {
				// Move mapping away from the last dirty window. Every volume
				// now has an independently verified, synced baseline.
				if !n.source && r.Round == 0 && !r.Final {
					if err := n.eachDisk((*node).prepareDevice); err != nil {
						return err
					}
				}
				n.diskReady = r.Final
				n.diskRound++
				n.diskIndex = 0
			}
		}
		return err
	}
	dir := n.memoryDir(r.Round, r.Final)
	switch {
	case n.source:
		if r.Final {
			if err := n.excludeOldFlows(); err != nil {
				return err
			}
		}
		err = writeImages(dir, out, n.h.compressImages(r))
	case r.Final:
		if n.w.Volume != nil && !n.diskReady {
			return errors.New("cannot stage an unverified volume")
		}
		err = stageRestore(n.mountAll, func() error {
			if err := n.receiveImages(dir, r, in); err != nil {
				return err
			}
			return n.startPages()
		})
	default:
		err = n.receiveImages(dir, r, in)
	}
	if err == nil {
		n.round++
		n.memoryReady = r.Final
	}
	return err
}

func (n *node) receiveImages(dir string, r Request, in *bufio.Reader) error {
	compressed := n.h.compressImages(r) && n.admitted == r.Final
	if err := readImages(dir, in, int64(n.w.MemoryMiB+128)*mib, compressed); err != nil || r.Round == 0 {
		return err
	}
	// The receiver cannot know the number of live passes in advance.
	// Nest the previous verified tree under the new image with one
	// same-tmpfs rename. Never accept a symlink from the wire.
	return os.Rename(n.memoryDir(r.Round-1, false), filepath.Join(dir, "parent"))
}

// After the final disk has been synced and verified, mount it while the
// last memory layer arrives. Both operations must finish before replying,
// even on disconnect. Only the later, separately fenced restore may run code
// inside the candidate container.
func stageRestore(mount, receive func() error) error {
	mounted := make(chan error, 1)
	go func() { mounted <- mount() }()
	return errors.Join(receive(), <-mounted)
}

func (h hello) compressImages(r Request) bool {
	if r.Final {
		return h.CompressFinalMemory
	}
	return h.CompressLiveMemory && r.Round > 0
}
