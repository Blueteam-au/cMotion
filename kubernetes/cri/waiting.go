package main

import (
	"context"

	"google.golang.org/grpc"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

type waitingObserver interface {
	scopeObserver
	PodSandboxStatus(context.Context, *v1.PodSandboxStatusRequest, ...grpc.CallOption) (*v1.PodSandboxStatusResponse, error)
}

// Kubelet may not have published the Pod IP yet. Bracket both local
// scope samples with direct reads from the same runtime connection.
func (r request) waitingNetwork(ctx context.Context, c waitingObserver, local func(request) (string, error)) (cristatus.WaitingSandbox, error) {
	var empty cristatus.WaitingSandbox
	if r.state != "waiting" || !cristatus.Target(r.uid, r.sandbox) || !cristatus.Target(r.uid, r.id) || r.id == r.sandbox {
		return empty, errScope
	}
	status := func() (cristatus.WaitingSandbox, error) {
		response, err := c.PodSandboxStatus(ctx, &v1.PodSandboxStatusRequest{PodSandboxId: r.sandbox})
		box := response.GetStatus()
		meta := box.GetMetadata()
		if err != nil || box.GetId() != r.sandbox || box.State != v1.PodSandboxState_SANDBOX_READY ||
			meta.GetUid() != r.uid || meta.Attempt != 0 || box.Labels[podUID] != r.uid ||
			box.Labels[podNamespace] != meta.Namespace || box.Labels[podName] != meta.Name ||
			len(box.GetNetwork().GetAdditionalIps()) != 0 {
			return empty, errScope
		}
		return cristatus.WaitingSandbox{Namespace: meta.Namespace, Name: meta.Name, IP: box.GetNetwork().GetIp(), Handler: box.RuntimeHandler}, nil
	}
	before, err := status()
	if err != nil {
		return empty, err
	}
	scope, err := r.retirement(ctx, c, local)
	if err != nil {
		return empty, err
	}
	after, err := status()
	if err != nil || ctx.Err() != nil || before != after {
		return empty, errScope
	}
	after.Scope = scope
	if !after.Valid() {
		return empty, errScope
	}
	return after, nil
}
