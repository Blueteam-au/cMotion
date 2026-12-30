package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/execlayout"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/restorefs"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

// Collect the runtime and kernel observations in one worker invocation.
// Never return the raw OCI or CRI response, which can include the environment.
type observation struct {
	Layout        string             `json:"layout,omitempty"`
	SystemdCgroup bool               `json:"systemdCgroup,omitempty"`
	CRI           *cristatus.Receipt `json:"cri,omitempty"`
	QoS           string             `json:"qos,omitempty"`
	Tree          tasktree.Receipt   `json:"tree,omitzero"`
	Sandbox       string             `json:"sandbox,omitempty"`
	Gone          bool               `json:"gone,omitempty"`
	PID           int                `json:"pid,omitempty"`
	Shim          int                `json:"shim,omitempty"`
	Image         string             `json:"image,omitempty"`
	MemoryBytes   *int64             `json:"memoryBytes,omitempty"`
	CPUNs         *int64             `json:"cpuNs,omitempty"`
}

func query(ctx context.Context, dst any, bin string, args ...string) error {
	data, err := exec.CommandContext(ctx, bin, args...).Output()
	if err != nil {
		return fmt.Errorf("%s observation failed: %w", bin, err)
	}
	return json.Unmarshal(data, dst)
}

func observe(uid, id, mode string) (observation, error) {
	return observeContainer(uid, id, mode, false)
}

func observeContainer(uid, id, mode string, starting bool) (observation, error) {
	var out observation
	mode, layout := strings.CutPrefix(mode, "layout-")
	mode, direct := strings.CutPrefix(mode, "cri-")
	mode, tree := strings.CutPrefix(mode, "tree-")
	if layout && (starting || tree || mode == "retired") {
		return out, errLayout
	}
	if direct && mode != "running" {
		return out, errors.New("direct CRI observation requires a running container")
	}
	if tree && (!treeSupported || mode == "retired") {
		return out, errors.New("unsupported process tree observation")
	}
	if !idPattern.MatchString(id) || !uidPattern.MatchString(uid) || !slices.Contains([]string{"running", "paused", "retired"}, mode) {
		return out, errors.New("invalid runtime observation")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if mode == "retired" {
		var tasks []struct{ ID string }
		if err := query(ctx, &tasks, runc, "--root", root, "list", "--format", "json"); err != nil {
			return out, err
		}
		for _, t := range tasks {
			if t.ID == id {
				return out, nil
			}
		}
		for _, leaf := range ocistatus.CgroupPaths(uid, id) {
			_, err := os.Stat("/sys/fs/cgroup" + leaf.Kernel)
			if err == nil {
				return out, nil
			}
			if !os.IsNotExist(err) {
				return out, err
			}
		}
		out.Gone = true
		return out, nil
	}
	s, err := loadSpec(id)
	if err != nil {
		return out, err
	}
	if s.uid != uid || s.kind != "container" {
		return out, errors.New("runtime Pod identity changed")
	}
	leaf, err := s.cgroup(id)
	if err != nil {
		return out, err
	}
	out.QoS, out.SystemdCgroup = leaf.QoS, leaf.Systemd
	group := leaf.Kernel
	cg := "/sys/fs/cgroup" + group
	var state struct {
		ID, Status  string
		Pid         int
		Annotations map[string]string
	}
	if err = query(ctx, &state, runc, "--root", root, "state", id); err != nil {
		return out, err
	}
	if state.ID != id || state.Pid < 2 || state.Status != mode || state.Annotations[cri+"sandbox-uid"] != uid {
		return out, errors.New("runc task or state changed")
	}
	base := "/proc/" + strconv.Itoa(state.Pid)
	actual, err := os.ReadFile(base + "/cgroup")
	if err != nil || strings.TrimSpace(string(actual)) != "0::"+group {
		return out, errors.New("wrong task cgroup")
	}
	events, err := os.ReadFile(cg + "/cgroup.events")
	want := "frozen 0"
	if mode == "paused" {
		want = "frozen 1"
	}
	if err != nil || !slices.Contains(strings.Split(string(events), "\n"), want) {
		return out, errors.New("kernel freezer disagrees with runc")
	}
	if tree {
		out.Tree, err = s.inspectTree(id, state.Pid)
		if err != nil {
			return out, err
		}
	} else {
		groupPIDs, err := os.ReadFile(cg + "/cgroup.procs")
		if err != nil || strings.TrimSpace(string(groupPIDs)) != strconv.Itoa(state.Pid) {
			return out, errors.New("requires one process per container")
		}
	}
	status, err := os.ReadFile(base + "/status")
	if err != nil {
		return out, err
	}
	fields := statusFields(string(status))
	if !slices.Equal(strings.Fields(fields["NSpid"]), []string{strconv.Itoa(state.Pid), "1"}) {
		return out, errors.New("expected sandboxed PID 1")
	}
	if err = s.checkCredentials(fields); err != nil {
		return out, err
	}
	out.PID = state.Pid
	out.Sandbox = s.sandbox
	out.Shim, err = strconv.Atoi(fields["PPid"])
	if err != nil || out.Shim < 2 {
		return out, errors.New("missing shim parent")
	}
	parent, err := os.ReadFile("/proc/" + strconv.Itoa(out.Shim) + "/comm")
	if err != nil || !strings.HasPrefix(string(parent), "containerd-shim") {
		return out, errors.New("unexpected init parent")
	}
	if err := restorefs.CheckPivot(out.PID, group); err != nil {
		return observation{}, err
	}
	if layout {
		out.Layout, err = execlayout.Read(out.PID, group)
		if err != nil {
			return observation{}, errLayout
		}
	}
	if mode == "paused" {
		return out, nil
	}
	if direct {
		args := []string{"inspect", "--socket", "/run/k3s/containerd/containerd.sock", "--pod-uid", uid, "--container-id", id}
		if starting {
			args = append(args, "--wait-start")
		}
		var receipt cristatus.Receipt
		if err = query(ctx, &receipt, "/opt/cmotion/cmotion-cri", args...); err != nil {
			return out, err
		}
		if !receipt.Valid() || receipt.UID != uid || receipt.ID != id || receipt.Namespace != ns || receipt.Name != s.name ||
			receipt.Container != s.annotations[cri+"container-name"] || receipt.Sandbox != s.sandbox || receipt.PID != out.PID ||
			receipt.Attempt != 0 || receipt.SandboxAttempt != 0 || !ocistatus.Pinned(receipt.Image) ||
			starting && receipt.Handler != "cmotion" {
			return out, errors.New("CRI task or sandbox disagrees with the OCI or kernel identity")
		}
		out.CRI = &receipt
		out.Image, out.CPUNs, out.MemoryBytes = receipt.Image, &receipt.CPUNs, &receipt.MemoryBytes
		return out, nil
	}
	var inspect struct {
		Info   struct{ PID json.Number }
		Status struct{ ID, ImageRef, State string }
	}
	for {
		if err = query(ctx, &inspect, "/bin/crictl", "inspect", id); err != nil {
			return out, err
		}
		if !starting || inspect.Status.ID != id || inspect.Status.State != "CONTAINER_CREATED" {
			break
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if inspect.Status.ID != id || inspect.Status.State != "CONTAINER_RUNNING" || inspect.Info.PID.String() != strconv.Itoa(out.PID) || !ocistatus.Pinned(inspect.Status.ImageRef) {
		return out, errors.New("CRI and runc disagree on the running container")
	}
	out.Image = inspect.Status.ImageRef
	var stats struct {
		Stats []struct {
			Attributes struct{ ID string }
			CPU        struct{ UsageCoreNanoSeconds struct{ Value json.Number } }
			Memory     struct{ WorkingSetBytes struct{ Value json.Number } }
		}
	}
	if err = query(ctx, &stats, "/bin/crictl", "stats", "-o", "json", id); err != nil {
		return out, err
	}
	if len(stats.Stats) != 1 || stats.Stats[0].Attributes.ID != id {
		return out, errors.New("missing CRI resource stats")
	}
	memory, err := stats.Stats[0].Memory.WorkingSetBytes.Value.Int64()
	if err != nil {
		return out, err
	}
	cpu, err := stats.Stats[0].CPU.UsageCoreNanoSeconds.Value.Int64()
	out.MemoryBytes, out.CPUNs = &memory, &cpu
	return out, err
}
