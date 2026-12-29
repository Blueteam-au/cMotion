package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	n "github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

func task(pid int) (bool, error) {
	root := fmt.Sprintf("/proc/%d", pid)
	exe, err := os.Readlink(root + "/exe")
	group, e := os.ReadFile(root + "/cgroup")
	own, f := os.ReadFile("/proc/1/cgroup")
	if err != nil || exe != "/motion" || e != nil || f != nil || string(group) != string(own) || !strings.HasPrefix(string(group), "0::") {
		return false, errors.New("child missing or outside supervisor cgroup v2")
	}
	threads, err := os.ReadDir(root + "/task")
	if err != nil || len(threads) == 0 {
		return false, errors.New("no child threads")
	}
	for _, t := range threads {
		b, err := os.ReadFile(root + "/task/" + t.Name() + "/status")
		if err != nil {
			return false, err
		}
		if !strings.Contains(string(b), "State:\tT (stopped)") {
			return false, nil
		}
	}
	return true, nil
}

func runCRIU(dir string, args ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "criu", append(args, "-D", dir, "--manage-cgroups=ignore", "-o", "criu.log")...)
	cmd.WaitDelay = time.Second
	b, err := cmd.CombinedOutput()
	if err != nil {
		logs, _ := os.ReadFile(filepath.Join(dir, "criu.log"))
		return fmt.Errorf("criu %s: %w %s %s", args[0], err, b, logs[max(0, len(logs)-1800):])
	}
	return nil
}
func build() (string, error) {
	version, err := exec.Command("criu", "--version").Output()
	if err != nil {
		return "", err
	}
	release, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return "", err
	}
	cpu, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(cpu), "\n") {
		if strings.HasPrefix(line, "flags") || strings.HasPrefix(line, "Features") {
			return fmt.Sprintf("%s/%s/%s/%s", runtime.GOARCH, strings.TrimSpace(string(release)), strings.TrimSpace(string(version)), n.Hash([]byte(line))), nil
		}
	}
	return "", errors.New("CPU features unavailable")
}
func (s *server) probe() (n.Witness, error) {
	var w n.Witness
	var err error
	for i := 0; i < 50; i++ {
		w, err = request("GET", n.Route{Address: "ledger"})
		if err == nil && w.Valid() {
			return w, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return w, err
}
func (s *server) agent(m n.Message) (n.Message, error) {
	var r n.Message
	persistent := os.Getenv("LOCAL_PVC") == "1"
	var err error
	if m.Op == "status" {
		r.Build, err = build()
		if err != nil {
			return r, err
		}
	} else if m.Tx == "" {
		return r, errors.New("transaction required")
	}
	switch m.Op {
	case "status":
		if persistent {
			data, e := contents(dataPath)
			if e != nil {
				return r, e
			}
			r.Disk = stamp(data)
		}
	case "seed":
		if s.pid != 0 || os.Getenv("ROLE") != "seed" {
			return r, errors.New("startup forbidden")
		}
		// Keep the original TIDs above the destination's bridge and supervisor.
		for i := 0; i < 50; i++ {
			if err = exec.Command("/bin/true").Run(); err != nil {
				return r, err
			}
		}
		cmd := exec.Command("/motion", "ledger")
		cmd.Env = []string{"GOMAXPROCS=2", "LOCAL_PVC=" + os.Getenv("LOCAL_PVC")}
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if err = cmd.Start(); err != nil {
			return r, err
		}
		s.pid = cmd.Process.Pid
		s.tx = m.Tx
	case "begin":
		if !s.ready || s.pid == 0 || s.tx != "" {
			return r, errors.New("source busy or unhealthy")
		}
		s.tx = m.Tx
		s.cache = nil
	case "stage", "restore":
		if s.pid != 0 || os.Getenv("ROLE") != m.Tx {
			return r, errors.New("replacement is not empty or transaction changed")
		}
		s.tx = m.Tx
		dir, err := os.MkdirTemp("", "incoming")
		if err != nil {
			return r, err
		}
		defer os.RemoveAll(dir)
		next, err := m.Image.Install(dir, s.cache)
		if err != nil {
			return r, err
		}
		s.cache = next
		if persistent != (m.Disk.Digest != "") {
			return r, errors.New("storage configuration mismatch")
		}
		if persistent {
			if err = appendDelta(dataPath, m.Disk); err != nil {
				return r, err
			}
			r.Disk = n.Disk{Digest: m.Disk.Digest, Size: m.Disk.Size}
		}
		if m.Op == "restore" {
			if persistent {
				ledger, e := contents(dataPath)
				if e != nil {
					return r, e
				}
				if e = installDB(database, ledger, m.Database, m.DatabaseDigest); e != nil {
					return r, e
				}
				r.DatabaseDigest = m.DatabaseDigest
			}
			pidfile := filepath.Join(dir, "pid")
			if err = runCRIU(dir, "restore", "-d", "--pidfile", pidfile); err != nil {
				return r, err
			}
			b, err := os.ReadFile(pidfile)
			if err != nil {
				return r, err
			}
			pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
			if err != nil || pid <= 1 {
				return r, errors.New("invalid restored pid")
			}
			s.pid = pid
		}
	case "copy", "stop":
		if !s.ready || s.tx != m.Tx {
			return r, errors.New("source not reserved")
		}
		mode := "--leave-running"
		if m.Op == "stop" {
			s.ready = false
			mode = "--leave-stopped"
			r.State, err = s.probe()
			if err != nil {
				return r, err
			}
		}
		dir, err := os.MkdirTemp("", "outgoing")
		if err != nil {
			return r, err
		}
		defer os.RemoveAll(dir)
		if err = runCRIU(dir, "dump", "-t", strconv.Itoa(s.pid), mode); err != nil {
			return r, err
		}
		if persistent {
			data, e := contents(dataPath)
			if e != nil {
				return r, e
			}
			if m.Op == "stop" {
				r.Database, e = snapshotDB(data)
				if e != nil {
					return r, e
				}
				r.DatabaseDigest = n.Hash(r.Database)
			}
			r.Disk, e = delta(data, m.Disk, r.State)
			if e != nil {
				return r, e
			}
		}
		r.Image, s.cache, r.Bytes, err = n.Capture(dir, s.cache)
		if err != nil {
			return r, err
		}
	case "resume", "enable":
		if s.tx != m.Tx || s.pid == 0 {
			return r, errors.New("agent transaction changed")
		}
		if persistent {
			data, e := contents(dataPath)
			if e != nil {
				return r, e
			}
			r.Disk = stamp(data)
		}
		if m.Op == "resume" {
			if _, err = task(s.pid); err != nil {
				return r, err
			}
			if err = syscall.Kill(s.pid, syscall.SIGCONT); err != nil {
				return r, err
			}
		}
	case "retire":
		if s.tx != m.Tx && os.Getenv("ROLE") != m.Tx {
			return r, errors.New("retirement transaction changed")
		}
		s.ready = false
		return r, nil
	default:
		return r, errors.New("invalid agent operation")
	}
	if s.pid != 0 {
		r.Stopped, err = task(s.pid)
		if err != nil {
			return r, err
		}
		if m.Op == "stop" && !r.Stopped {
			return r, errors.New("source fence failed")
		}
		if !r.Stopped && m.Op != "copy" {
			r.State, err = s.probe()
			if err != nil {
				return r, err
			}
			if m.Op == "restore" && r.State != m.State {
				return r, errors.New("restored process witness differs")
			}
			if m.Op == "seed" || m.Op == "enable" || m.Op == "resume" {
				s.ready = true
				select {
				case <-s.firstReady:
				default:
					close(s.firstReady)
				}
				s.tx = ""
				s.cache = nil
			}
		}
	}
	r.Tx = s.tx
	r.Ready = s.ready
	r.Route = s.route
	return r, nil
}
