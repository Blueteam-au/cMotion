//go:build linux && go1.26

package main

import (
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

const treeSupported = true

func readPIDs(path string) ([]int, error) {
	data, err := os.ReadFile(path + "/cgroup.procs")
	if err != nil {
		return nil, err
	}
	ids := strings.Fields(string(data))
	if len(ids) < 2 || len(ids) > tasktree.MaxProcesses {
		return nil, errors.New("unexpected process tree size")
	}
	pids := make([]int, len(ids))
	for i, id := range ids {
		pid, err := strconv.Atoi(id)
		if err != nil || pid <= 1 || strconv.Itoa(pid) != id {
			return nil, errors.New("invalid process in cgroup")
		}
		pids[i] = pid
	}
	slices.Sort(pids)
	if len(slices.Compact(pids)) != len(pids) {
		return nil, errors.New("duplicate process in cgroup")
	}
	stat, err := os.ReadFile(path + "/cgroup.stat")
	if err != nil || !slices.Contains(strings.Split(string(stat), "\n"), "nr_descendants 0") {
		return nil, errors.New("unexpected child cgroup")
	}
	return pids, nil
}

func executable(path string) ([32]byte, error) {
	var digest [32]byte
	const limit = 128 << 20
	f, err := os.Open(path)
	if err != nil {
		return digest, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() <= 0 || stat.Size() > limit {
		return digest, errors.New("unexpected executable")
	}
	h := sha256.New()
	if n, err := io.Copy(h, io.LimitReader(f, limit+1)); err != nil || n != stat.Size() {
		return digest, errors.New("cannot verify executable")
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

// Return only the guest-visible topology digest. Credentials, namespace
// membership and parentage are checked separately on each worker.
func (s spec) describe(group string, init int, pids []int, stopped bool) (tasktree.Receipt, error) {
	var empty tasktree.Receipt
	root := "/proc/" + strconv.Itoa(init)
	lookup := map[int]int{}
	members := make([]tasktree.Member, len(pids))
	for i, pid := range pids {
		dir := "/proc/" + strconv.Itoa(pid)
		cg, err := os.ReadFile(dir + "/cgroup")
		if err != nil || strings.TrimSpace(string(cg)) != "0::"+group {
			return empty, errors.New("process escaped its container cgroup")
		}
		raw, err := os.ReadFile(dir + "/status")
		if err != nil {
			return empty, err
		}
		fields := statusFields(string(raw))
		v := strings.Fields(fields["NSpid"])
		if len(v) != 2 || v[0] != strconv.Itoa(pid) || fields["TracerPid"] != "0" ||
			stopped && fields["State"] != "T (stopped)" || !stopped && !slices.Contains([]string{"S (sleeping)", "R (running)", "D (disk sleep)"}, fields["State"]) {
			return empty, errors.New("unexpected process state, tracer or PID namespace")
		}
		if err = s.checkCredentials(fields); err != nil {
			return empty, err
		}
		for _, ns := range []string{"net", "ipc", "uts", "mnt", "pid", "cgroup", "user"} {
			original, a := os.Stat(root + "/ns/" + ns)
			current, b := os.Stat(dir + "/ns/" + ns)
			if a != nil || b != nil || !os.SameFile(original, current) {
				return empty, errors.New("process tree spans multiple namespaces")
			}
		}
		inner, a := strconv.Atoi(v[1])
		parent, b := strconv.Atoi(fields["PPid"])
		if a != nil || b != nil || parent < 1 || (pid == init) != (inner == 1) || pid == init && stopped && parent != os.Getppid() {
			return empty, errors.New("unexpected process parent")
		}
		lookup[pid] = inner
		sum, err := executable(dir + "/exe")
		if err != nil {
			return empty, err
		}
		members[i] = tasktree.Member{PID: inner, Parent: parent, Executable: sum}
	}
	for i, m := range members {
		members[i].Parent = lookup[m.Parent]
	}
	verify, err := readPIDs("/sys/fs/cgroup" + group)
	if err != nil || !slices.Equal(pids, verify) {
		return empty, errors.New("membership changed during observation")
	}
	return tasktree.Describe(members)
}

func (s spec) inspectTree(id string, init int) (tasktree.Receipt, error) {
	leaf, err := s.cgroup(id)
	group := leaf.Kernel
	if err != nil {
		return tasktree.Receipt{}, err
	}
	ids, err := readPIDs("/sys/fs/cgroup" + group)
	if err != nil {
		return tasktree.Receipt{}, err
	}
	return s.describe(group, init, ids, false)
}

func freezer(path string, value string) error {
	f, err := os.OpenFile(path+"/cgroup.freeze", os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		events, err := os.ReadFile(path + "/cgroup.events")
		if err != nil {
			return err
		}
		if slices.Contains(strings.Split(string(events), "\n"), "frozen "+value) {
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	return errors.New("cgroup freezer did not converge")
}

// CRIU leaves every task stopped. The ordinary runc signal path targets
// only PID 1. Acquire stable pidfds first, validate all stopped processes,
// then queue SIGCONT for the whole tree behind a separate freezer fence.
// A partial signal failure must never thaw a partially resumed application.
func (s spec) resumeTree(id string, init int, want tasktree.Receipt) error {
	leaf, err := s.cgroup(id)
	group := leaf.Kernel
	if err != nil {
		return err
	}
	path := "/sys/fs/cgroup" + group
	ids, err := readPIDs(path)
	if err != nil || !want.Valid() || len(ids) != want.Count {
		return errors.New("tree membership differs from ticket")
	}
	handles := make([]*os.Process, 0, len(ids))
	for _, pid := range ids {
		p, err := os.FindProcess(pid)
		if err != nil {
			return err
		}
		defer p.Release()
		if err = p.WithHandle(func(uintptr) {}); err != nil {
			return errors.New("pidfd unavailable")
		}
		handles = append(handles, p)
	}
	got, err := s.describe(group, init, ids, true)
	if err != nil {
		return err
	}
	if got != want {
		return errors.New("restored process ancestry or executable changed")
	}
	value, err := os.ReadFile(path + "/cgroup.freeze")
	if err != nil || strings.TrimSpace(string(value)) != "0" {
		return errors.New("unexpected prior freeze")
	}
	if err = freezer(path, "1"); err != nil {
		return err
	}
	current, err := readPIDs(path)
	if err != nil || !slices.Equal(ids, current) {
		return errors.New("tree changed during freeze")
	}
	if _, err = os.Stat(s.dir() + "/cancel"); !errors.Is(err, os.ErrNotExist) {
		return errors.New("tree restore cancelled")
	}
	for _, p := range handles {
		if err = p.Signal(syscall.SIGCONT); err != nil {
			return err
		}
	}
	current, err = readPIDs(path)
	if err != nil || !slices.Equal(ids, current) {
		return errors.New("tree changed before thaw")
	}
	return freezer(path, "0")
}
