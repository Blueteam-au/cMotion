package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

func run(timeout time.Duration, program string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if program == "docker" {
		// A root user's selected Docker context must never redirect operations
		// off-host. The PID, runc state and loop mounts are all local.
		args = append([]string{"--host", "unix:///run/docker.sock"}, args...)
	}
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.WaitDelay = 2 * time.Second
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("%s: %w", program, ctx.Err())
		}
		// Never include argv, container configuration, or full diagnostic dumps.
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			msg := strings.TrimSpace(string(exit.Stderr))
			if len(msg) > 700 {
				msg = msg[:700]
			}
			if msg != "" {
				return "", fmt.Errorf("%s: %s", program, msg)
			}
		}
		return "", fmt.Errorf("%s: %w", program, err)
	}
	return strings.TrimSpace(string(out)), nil
}
func docker(args ...string) (string, error) { return run(45*time.Second, "docker", args...) }

type instance struct {
	Name  string
	ID    string `json:"Id"`
	Image string
	State struct {
		Status                      string
		Running, Paused, Restarting bool
		Pid                         int
	}
	Config struct {
		Labels map[string]string
		Image  string
	}
	HostConfig struct {
		Annotations                map[string]string
		SecurityOpt                []string
		NetworkMode                string
		ReadonlyRootfs, Privileged bool
		RestartPolicy              struct{ Name string }
		Runtime                    string
		Memory                     int64
		MemorySwap                 int64
	}
	Mounts          []dockerMount
	NetworkSettings struct{ Networks map[string]endpointSettings }
}

func (i *instance) live() bool {
	return i != nil && i.State.Status == "running" && i.State.Running && !i.State.Paused && !i.State.Restarting && i.State.Pid > 0
}
func (i *instance) stopped() bool {
	return i != nil && i.State.Status == "exited" && !i.State.Running && i.State.Pid == 0
}
func (n *node) name(kind string) string { return "c4m-" + kind + "-" + n.memberKey() }

const label = "au.blueteam.c4-migrate."

var containerID = regexp.MustCompile(`^[a-f0-9]{64}$`)

func (n *node) find(kind string) (*instance, error) {
	i, err := inspectContainer(engine, n.name(kind))
	if err != nil || i == nil {
		return nil, err
	}
	labs := i.Config.Labels
	if n.member != nil && (labs[label+"service"] != n.h.Service || kind == "app" && (labs[composeLabel+"service"] != n.h.Service || labs[composeLabel+"project"] != n.h.Name)) {
		return nil, errors.New("wrong Compose service identity")
	}
	if labs[label+"generation"] != n.owner.Generation || labs[label+"fingerprint"] != n.owner.Fingerprint || labs[label+"kind"] != kind || labs[label+"workload"] != n.h.Name {
		return nil, fmt.Errorf("refusing to touch unrelated container %s", n.name(kind))
	}
	if i.HostConfig.RestartPolicy.Name != "no" || i.HostConfig.Privileged || !i.HostConfig.ReadonlyRootfs ||
		len(i.HostConfig.SecurityOpt) != 1 || i.HostConfig.SecurityOpt[0] != "no-new-privileges" {
		return nil, fmt.Errorf("unexpected runtime policy for %s", kind)
	}
	return i, nil
}
func (n *node) labels(kind string) []string {
	args := []string{"--name", n.name(kind), "--label", label + "workload=" + n.h.Name,
		"--label", label + "generation=" + n.owner.Generation, "--label", label + "fingerprint=" + n.owner.Fingerprint,
		"--label", label + "kind=" + kind, "--read-only", "--restart=no", "--no-healthcheck", "--security-opt=no-new-privileges"}
	if n.member != nil {
		args = append(args, "--label", label+"service="+n.h.Service)
	}
	return args
}
func (n *node) containers(restore bool) error {
	net, err := n.find("net")
	if err != nil {
		return err
	}
	if net == nil {
		args := append([]string{"run", "-d"}, n.labels("net")...)
		args = append(args, n.networkArgs()...)
		args = append(args, "--cap-drop=ALL", helperImage, "sleep", "infinity")
		if _, err = docker(args...); err != nil {
			return err
		}
		if net, err = n.find("net"); err != nil {
			return err
		}
	}
	if !net.live() {
		return errors.New("network holder not running")
	}
	app, err := n.find("app")
	if err != nil {
		return err
	}
	if app == nil {
		args := append([]string{"create"}, n.labels("app")...)
		args = append(args, n.serviceArgs()...)
		limit := strconv.Itoa(n.w.MemoryMiB) + "m"
		args = append(args, "--network", "container:"+net.ID, "--memory", limit, "--memory-swap", limit)
		if restore {
			// CRIU provides the running process. If the daemon silently uses
			// an ordinary runtime, fail instead of booting a fresh writer.
			args = append(args, "--runtime", n.runtime(), "--entrypoint", restoreOnly)
		}
		if n.member != nil || restore && n.h.StageStopped && !n.source {
			args = append(args, "--annotation", "org.criu.config="+n.work("runc.conf"))
		}
		mounts, err := n.mountArgs()
		if err != nil {
			return err
		}
		args = append(args, mounts...)
		args = append(args, n.w.Image)
		if !restore {
			args = append(args, n.w.Command...)
		}
		if _, err = docker(args...); err != nil {
			return err
		}
		if app, err = n.find("app"); err != nil {
			return err
		}
	}
	if err = n.validateApp(app, net); err != nil {
		return err
	}
	if (app.HostConfig.Runtime == n.runtime()) != restore {
		return errors.New("wrong Docker runtime")
	}
	return nil
}
func (n *node) validateApp(app, net *instance) error {
	if app == nil || !net.live() || app.HostConfig.NetworkMode != "container:"+net.ID ||
		app.Config.Image != n.w.Image || net.Config.Image != helperImage || app.HostConfig.Memory != int64(n.w.MemoryMiB)*mib ||
		app.HostConfig.MemorySwap != app.HostConfig.Memory {
		return errors.New("unexpected container topology, image or memory limit")
	}
	if (n.member != nil || n.h.StageStopped && !n.source && app.HostConfig.Runtime == n.runtime()) &&
		app.HostConfig.Annotations["org.criu.config"] != n.work("runc.conf") {
		return errors.New("Docker omitted the stopped restore annotation")
	}
	if _, _, err := n.serviceAddress(net); err != nil {
		return err
	}
	return n.validateMounts(app.Mounts)
}
func (n *node) removeContainers(force bool) error {
	for _, kind := range []string{"app", "net"} {
		i, err := n.find(kind)
		if err != nil {
			return err
		}
		if i == nil {
			continue
		}
		flags := []string{"rm"}
		if kind == "net" || force {
			flags = append(flags, "-f")
		} else if !i.stopped() && i.State.Status != "created" {
			return errors.New("refusing to remove active source")
		}
		if _, err = docker(append(flags, i.ID)...); err != nil {
			return err
		}
		check, err := n.find(kind)
		if err != nil {
			return err
		}
		if check != nil {
			return fmt.Errorf("failed to remove %s", kind)
		}
	}
	return nil
}

const restoreOnly = "/proc/self/c4-migrate-requires-criu"

func (n *node) health() error {
	app, err := n.find("app")
	if err != nil {
		return err
	}
	net, err := n.find("net")
	if err != nil {
		return err
	}
	if err = n.validateApp(app, net); err != nil {
		return err
	}
	// Reject an unsupported process tree during check, before sending
	// the baseline. Repeat at admission because the workload can fork.
	if n.source && n.h.StageStopped {
		if err := n.singleProcess(app); err != nil {
			return err
		}
	}
	if err := n.verifyMounts(true); err != nil {
		return err
	}
	_, err = n.probe()
	return err
}
func (n *node) launch() error {
	i, err := n.find("app")
	if err != nil {
		return err
	}
	if i.live() {
		return nil
	}
	// Only a retry of an uncommitted bootstrap may start an exited
	// regular task. Never substitute a fresh process for a checkpoint.
	retry := n.reserved && !n.h.Cold && n.h.Source.Node == "" && i.stopped() && i.HostConfig.Runtime == "runc"
	if i == nil || i.State.Status != "created" && !retry {
		return errors.New("expected prepared task")
	}
	return startContainer(engine, i.ID)
}
func (n *node) probe() (string, error) {
	app, err := n.find("app")
	if err != nil {
		return "", err
	}
	if !app.live() {
		return "", errors.New("Docker task is not running")
	}
	if err := n.verifyLimit(app); err != nil {
		return "", err
	}
	if err := n.checkPages(); err != nil {
		return "", err
	}
	timeout := 3 * time.Second
	if n.h.Source.Node == "" || n.coldBoot {
		timeout = 25 * time.Second
		if n.member != nil {
			timeout = 5 * time.Minute
		}
	}
	client := http.Client{Timeout: 800 * time.Millisecond, Transport: &http.Transport{DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ip, port := n.ip, n.w.Port
	if n.member != nil {
		holder, err := n.find("net")
		if err != nil {
			return "", err
		}
		ip, port, err = n.serviceAddress(holder)
		if err != nil {
			return "", err
		}
	}
	endpoint := fmt.Sprintf("http://%s:%d%s", ip, port, n.w.HealthPath)
	for until := time.Now().Add(timeout); time.Now().Before(until); time.Sleep(75 * time.Millisecond) {
		resp, err := client.Get(endpoint)
		if err != nil {
			if n.member != nil && timeout > 3*time.Second {
				current, e := n.find("app")
				if e != nil {
					return "", e
				}
				if !current.live() || current.ID != app.ID {
					return "", errors.New("service exited during startup")
				}
			}
			continue
		}
		b, err := io.ReadAll(io.LimitReader(resp.Body, 16385))
		resp.Body.Close()
		if err == nil && resp.StatusCode == 200 && len(b) <= 16384 {
			return fmt.Sprintf("%x", sha256.Sum256(b)), nil
		}
	}
	return "", errors.New("HTTP readiness probe failed")
}

func (n *node) verifyLimit(app *instance) error {
	if !app.live() || !containerID.MatchString(app.ID) {
		return errors.New("cannot verify cgroup of a stopped task")
	}
	expected := "/system.slice/docker-" + app.ID + ".scope"
	cg, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", app.State.Pid))
	if err != nil || strings.TrimSpace(string(cg)) != "0::"+expected {
		return errors.New("task is not in its expected systemd cgroup")
	}
	limit, err := os.ReadFile(filepath.Join("/sys/fs/cgroup", expected, "memory.max"))
	if err != nil || strings.TrimSpace(string(limit)) != strconv.FormatInt(int64(n.w.MemoryMiB)*mib, 10) {
		return errors.New("effective memory limit differs from workload")
	}
	return nil
}

func (n *node) compatibility() (string, error) {
	info, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "", err
	}
	var details []string
	if n.w.Volume != nil {
		details = append(details, "tracking="+trackingMode())
		if trackingMode() != "full" {
			if _, err = run(5*time.Second, "era_invalidate", "--version"); err != nil {
				return "", err
			}
			if n.source {
				if err := n.eachDisk(func(d *node) error {
					if ok, err := d.mapped(); err != nil || !ok {
						return errors.New("stop and cold-start to enable the change tracker")
					}
					return nil
				}); err != nil {
					return "", err
				}
			}
		}
	}
	if localPaging() {
		if _, err = run(10*time.Second, "criu", "check", "--feature", "uffd"); err != nil {
			return "", err
		}
		details = append(details, "c4-local-paging-v2")
	}
	cpuStart := len(details)
	for _, ln := range strings.SplitN(string(info), "\n\n", 2)[0:1] {
		for _, line := range strings.Split(ln, "\n") {
			k, v, _ := strings.Cut(line, ":")
			switch strings.TrimSpace(k) {
			case "vendor_id", "model name", "cpu family", "model", "stepping", "flags":
				details = append(details, strings.TrimSpace(v))
			}
		}
	}
	if len(details)-cpuStart < 5 {
		return "", errors.New("unsupported CPU, expected x86-64")
	}
	// Two patched packages can advertise the same upstream version. Compare
	// the binaries actually selected by the Nix wrapper before holding traffic.
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	for _, program := range []string{self, "criu", "runc"} {
		path, err := exec.LookPath(program)
		if err != nil {
			return "", err
		}
		f, err := os.Open(path)
		if err != nil {
			return "", err
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		f.Close()
		if err != nil {
			return "", err
		}
		details = append(details, fmt.Sprintf("binary=%x", h.Sum(nil)))
	}
	for _, cmd := range [][]string{
		{"uname", "-mr"}, {"criu", "--version"}, {"runc", "--version"},
		{"docker", "version", "--format", "{{.Server.Version}} {{range .Server.Components}}{{.Name}}={{.Version}} {{end}}"},
		{"docker", "info", "--format", "{{.CgroupVersion}} {{.CgroupDriver}} {{.Driver}}"},
		{"docker", "image", "inspect", "--format", "{{.Id}}", n.w.Image, helperImage},
	} {
		out, err := run(15*time.Second, cmd[0], cmd[1:]...)
		if err != nil {
			return "", err
		}
		details = append(details, out)
	}
	for _, cmd := range [][]string{{"criu", "check"}, {"criu", "check", "--feature", "mem_dirty_track"}} {
		if _, err := run(20*time.Second, cmd[0], cmd[1:]...); err != nil {
			return "", err
		}
	}
	mount, err := run(5*time.Second, "findmnt", "-r", "-n", "-o", "FSTYPE,OPTIONS", "--mountpoint", filepath.Dir(n.slot))
	if err != nil || !privateStaging(mount) {
		return "", errors.New("use the private noswap staging tmpfs from the NixOS module")
	}
	settings, err := docker("info", "--format", "{{.ExperimentalBuild}} {{if index .Runtimes \""+n.runtime()+"\"}}yes{{end}} {{.CgroupVersion}} {{.CgroupDriver}} {{.DefaultRuntime}}")
	if err != nil || settings != "true yes 2 systemd runc" {
		return "", errors.New("configure experimental rootful Docker with c4-restore, runc and systemd cgroup v2")
	}
	volumes, err := docker("image", "inspect", "--format", "{{json .Config.Volumes}}", n.w.Image)
	if err != nil {
		return "", err
	}
	var declared map[string]any
	if json.Unmarshal([]byte(volumes), &declared) != nil {
		return "", errors.New("could not inspect image volumes")
	}
	for path := range declared {
		found := false
		for _, d := range n.disks() {
			found = found || d.w.Volume.Target == path
		}
		if !found {
			return "", errors.New("all image volumes must match the managed data mount")
		}
	}
	sort.Strings(details)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(details, "\x00")))), nil
}

func privateStaging(mount string) bool {
	fs, opts, ok := strings.Cut(mount, " ")
	if !ok || fs != "tmpfs" {
		return false
	}
	for _, opt := range []string{"noswap", "mode=700", "nodev", "noexec", "nosuid"} {
		if !strings.Contains(","+opts+",", ","+opt+",") {
			return false
		}
	}
	return true
}
