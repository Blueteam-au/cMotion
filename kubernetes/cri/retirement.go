package main

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

type scopeObserver interface {
	Version(context.Context, *v1.VersionRequest, ...grpc.CallOption) (*v1.VersionResponse, error)
	ListPodSandbox(context.Context, *v1.ListPodSandboxRequest, ...grpc.CallOption) (*v1.ListPodSandboxResponse, error)
	ListContainers(context.Context, *v1.ListContainersRequest, ...grpc.CallOption) (*v1.ListContainersResponse, error)
}

var errScope = errors.New("single-container Pod, sandbox, local runtime or cgroup state unconfirmed")

// Query by Kubernetes UID and independently by runtime identifiers. A
// different attempt under the original UID blocks retirement even when
// the old container has gone. containerd may retain stopped metadata.
func (r request) scope(ctx context.Context, c scopeObserver) error {
	// While the shim's create call is blocked, the sandbox must
	// be Ready and the sole application container still Created.
	live := r.state == "active" || r.state == "waiting"
	want := v1.ContainerState_CONTAINER_EXITED
	switch r.state {
	case "waiting":
		want = v1.ContainerState_CONTAINER_CREATED
	case "active":
		want = v1.ContainerState_CONTAINER_RUNNING
	case "retired":
	default:
		return errScope
	}
	selector := map[string]string{podUID: r.uid}
	for _, filter := range []*v1.PodSandboxFilter{{LabelSelector: selector}, {Id: r.sandbox}} {
		out, err := c.ListPodSandbox(ctx, &v1.ListPodSandboxRequest{Filter: filter})
		if err != nil || out == nil || len(out.Items) > 1 || live && len(out.Items) != 1 {
			return errScope
		}
		for _, box := range out.Items {
			if box.GetId() != r.sandbox || box.GetMetadata().GetUid() != r.uid || box.Metadata.Attempt != 0 ||
				box.Labels[podUID] != r.uid || live && box.State != v1.PodSandboxState_SANDBOX_READY ||
				!live && box.State != v1.PodSandboxState_SANDBOX_NOTREADY {
				return errScope
			}
		}
	}
	for _, filter := range []*v1.ContainerFilter{{LabelSelector: selector}, {PodSandboxId: r.sandbox}, {Id: r.id}} {
		out, err := c.ListContainers(ctx, &v1.ListContainersRequest{Filter: filter})
		if err != nil || out == nil || len(out.Containers) > 1 || live && len(out.Containers) != 1 {
			return errScope
		}
		for _, task := range out.Containers {
			if task.GetId() != r.id || task.PodSandboxId != r.sandbox || task.Metadata == nil || task.Metadata.Attempt != 0 ||
				task.Labels[podUID] != r.uid || task.State != want {
				return errScope
			}
		}
	}
	return nil
}

func (r request) retirement(ctx context.Context, c scopeObserver, local func(request) (string, error)) (cristatus.PodScope, error) {
	var empty, first cristatus.PodScope
	if !cristatus.Target(r.uid, r.id) || !cristatus.Target(r.uid, r.sandbox) || r.id == r.sandbox ||
		r.state != "active" && r.state != "retired" && r.state != "waiting" {
		return empty, errScope
	}
	for pass := 0; pass < 2; pass++ {
		endpoint, err := local(r)
		if err != nil || endpoint == "" {
			return empty, errScope
		}
		v, err := c.Version(ctx, &v1.VersionRequest{Version: "0.1.0"})
		if err != nil || v.GetRuntimeName() != "containerd" || v.RuntimeApiVersion != "v1" || v.RuntimeVersion == "" {
			return empty, errScope
		}
		if err = r.scope(ctx, c); err != nil {
			return empty, errScope
		}
		end, err := local(r)
		sample := cristatus.PodScope{UID: r.uid, ID: r.id, Sandbox: r.sandbox, Endpoint: endpoint,
			RuntimeVersion: v.RuntimeVersion, State: r.state}
		if err != nil || end != endpoint || pass == 1 && sample != first || ctx.Err() != nil {
			return empty, errScope
		}
		if pass == 0 {
			first = sample
			select {
			case <-ctx.Done():
				return empty, errScope
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	return first, nil
}
