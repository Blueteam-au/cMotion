package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"google.golang.org/grpc"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/restorefs"
)

// Keep the allowed calls explicit. In particular there is no exec,
// checkpoint, create, start, stop or remove operation.
type observer interface {
	Version(context.Context, *v1.VersionRequest, ...grpc.CallOption) (*v1.VersionResponse, error)
	ContainerStatus(context.Context, *v1.ContainerStatusRequest, ...grpc.CallOption) (*v1.ContainerStatusResponse, error)
	PodSandboxStatus(context.Context, *v1.PodSandboxStatusRequest, ...grpc.CallOption) (*v1.PodSandboxStatusResponse, error)
	ContainerStats(context.Context, *v1.ContainerStatsRequest, ...grpc.CallOption) (*v1.ContainerStatsResponse, error)
}

const (
	podUID        = "io.kubernetes.pod.uid"
	podName       = "io.kubernetes.pod.name"
	podNamespace  = "io.kubernetes.pod.namespace"
	containerName = "io.kubernetes.container.name"
)

// Containerd-specific extension. Never emit the raw response or server
// errors. They can include the whole OCI spec, paths and environment.
type taskInfo struct {
	Sandbox     string `json:"sandboxID"`
	PID         int    `json:"pid"`
	Removing    *bool  `json:"removing"`
	RuntimeType string `json:"runtimeType"`
}

var (
	errContainer = errors.New("CRI container identity, state or containerd task metadata unavailable or inconsistent")
	errSandbox   = errors.New("CRI sandbox is unready or differs from the running Pod")
	errStats     = errors.New("CRI statistics missing or inconsistent with the running task")
)

type observation struct {
	cristatus.Identity
	spec json.RawMessage
}

func (r request) task(ctx context.Context, c observer, wait bool) (observation, error) {
	for {
		out, err := c.ContainerStatus(ctx, &v1.ContainerStatusRequest{ContainerId: r.id, Verbose: true})
		s := out.GetStatus()
		labels := s.GetLabels()
		if err != nil || s.GetId() != r.id || labels[podUID] != r.uid || s.GetMetadata().GetName() == "" ||
			labels[containerName] != s.Metadata.Name || labels[podName] == "" || labels[podNamespace] == "" {
			return observation{}, errContainer
		}
		var info taskInfo
		if json.Unmarshal([]byte(out.Info["info"]), &info) != nil || info.Removing == nil || *info.Removing ||
			!cristatus.Target(r.uid, info.Sandbox) || info.RuntimeType != "io.containerd.runc.v2" {
			return observation{}, errContainer
		}
		if wait && s.State == v1.ContainerState_CONTAINER_CREATED {
			select {
			case <-ctx.Done():
				return observation{}, errContainer
			case <-time.After(5 * time.Millisecond):
				continue
			}
		}
		if s.State != v1.ContainerState_CONTAINER_RUNNING || info.PID < 2 || s.StartedAt <= 0 || s.FinishedAt != 0 {
			return observation{}, errContainer
		}
		id := cristatus.Identity{UID: r.uid, ID: r.id, Name: labels[podName], Namespace: labels[podNamespace],
			Container: s.Metadata.Name, Attempt: s.Metadata.Attempt, Image: s.ImageRef, StartedAt: s.StartedAt,
			PID: info.PID, Sandbox: info.Sandbox, RuntimeType: info.RuntimeType}
		var spec struct{ RuntimeSpec json.RawMessage }
		if r.auditOCI && (json.Unmarshal([]byte(out.Info["info"]), &spec) != nil || len(spec.RuntimeSpec) == 0) {
			return observation{}, errContainer
		}
		return observation{Identity: id, spec: spec.RuntimeSpec}, nil
	}
}

func (r request) inspect(ctx context.Context, c observer) (cristatus.Receipt, error) {
	return r.inspectWith(ctx, c, liveExecution)
}

func (r request) inspectWith(ctx context.Context, c observer, sampleExecution func(cristatus.Identity, ocistatus.Facts) (string, error)) (cristatus.Receipt, error) {
	var empty cristatus.Receipt
	if !cristatus.Target(r.uid, r.id) {
		return empty, errContainer
	}
	v, err := c.Version(ctx, &v1.VersionRequest{Version: "0.1.0"})
	if err != nil || v.GetRuntimeName() != "containerd" || v.RuntimeApiVersion != "v1" {
		return empty, errors.New("expected local containerd with CRI v1")
	}
	first, err := r.task(ctx, c, r.wait)
	if err != nil {
		return empty, err
	}
	id := first.Identity
	sb, err := c.PodSandboxStatus(ctx, &v1.PodSandboxStatusRequest{PodSandboxId: id.Sandbox})
	s := sb.GetStatus()
	m := s.GetMetadata()
	if err != nil || s.GetId() != id.Sandbox || s.State != v1.PodSandboxState_SANDBOX_READY ||
		m.GetUid() != id.UID || m.Name != id.Name || m.Namespace != id.Namespace {
		return empty, errSandbox
	}
	result := cristatus.Receipt{Identity: id}
	result.RuntimeVersion = v.RuntimeVersion
	result.IP = s.GetNetwork().GetIp()
	result.Handler = s.RuntimeHandler
	result.SandboxAttempt = m.Attempt
	if !result.Valid() {
		return empty, errSandbox
	}
	var layout string
	if r.auditOCI {
		result.OCI, err = ocistatus.Inspect(first.spec, id.Target(), time.Now())
		if err != nil {
			return empty, err
		}
	}
	if r.auditExecution {
		if !r.auditOCI || sampleExecution == nil {
			return empty, errExecution
		}
		layout, err = sampleExecution(result.Identity, result.OCI.Facts)
		if errors.Is(err, restorefs.ErrPivot) {
			return empty, restorefs.ErrPivot
		}
		if err != nil || layout == "" {
			return empty, errExecution
		}
	}
	stats, err := c.ContainerStats(ctx, &v1.ContainerStatsRequest{ContainerId: r.id})
	sample := stats.GetStats()
	attrs := sample.GetAttributes()
	labels := attrs.GetLabels()
	cpu := sample.GetCpu().GetUsageCoreNanoSeconds()
	mem := sample.GetMemory().GetWorkingSetBytes()
	if err != nil || attrs.GetId() != r.id || labels[podUID] != r.uid || labels[podName] != id.Name ||
		labels[podNamespace] != id.Namespace || labels[containerName] != id.Container ||
		cpu == nil || mem == nil || cpu.Value > math.MaxInt64 || mem.Value > math.MaxInt64 {
		return empty, errStats
	}
	result.CPUNs = int64(cpu.Value)
	result.MemoryBytes = int64(mem.Value)
	again, err := r.task(ctx, c, false)
	if err != nil || again.Identity != id || !bytes.Equal(again.spec, first.spec) || ctx.Err() != nil {
		return empty, errContainer
	}
	if r.auditExecution {
		last, err := sampleExecution(result.Identity, result.OCI.Facts)
		if errors.Is(err, restorefs.ErrPivot) {
			return empty, restorefs.ErrPivot
		}
		if err != nil || last != layout || ctx.Err() != nil {
			return empty, errExecution
		}
		result.OCI, err = result.OCI.WithExecution(id.Target(), last)
		if err != nil {
			return empty, errExecution
		}
	}
	return result, nil
}
