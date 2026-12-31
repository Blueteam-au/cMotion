package main

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type waitingFixture struct {
	*scopeFixture
	reads int
	alter func(*v1.PodSandboxStatus)
}

func (s *waitingFixture) PodSandboxStatus(_ context.Context, req *v1.PodSandboxStatusRequest, _ ...grpc.CallOption) (*v1.PodSandboxStatusResponse, error) {
	if req.PodSandboxId != testSandbox || req.Verbose {
		return nil, errScope
	}
	s.reads++
	if s.reads == 2 && s.alter != nil {
		s.alter(s.box.Status)
	}
	return s.box, nil
}

func TestInspectWaitingSandboxNetwork(t *testing.T) {
	args := []string{"retirement", "--include-network", "--pod-uid", testUID, "--container-id", testID, "--sandbox-id", testSandbox, "--state", "waiting"}
	r, err := parse(args)
	if err != nil || !r.network {
		t.Fatal(err)
	}
	for _, state := range []string{"active", "retired"} {
		args[len(args)-1] = state
		if _, err := parse(args); err == nil {
			t.Fatal("network is only for a waiting reservation")
		}
	}
	start := func() *waitingFixture {
		_, f := scopeTest(true)
		f.containers[0].State = v1.ContainerState_CONTAINER_CREATED
		f.box.Status.Labels = labels()
		return &waitingFixture{scopeFixture: f}
	}
	local := func(request) (string, error) { return testID, nil }
	f := start()
	got, err := r.waitingNetwork(t.Context(), f, local)
	if err != nil || !got.Valid() || got.Scope.Sandbox != r.sandbox || got.IP != "10.42.0.23" || got.Scope.Endpoint != testID || f.reads != 2 {
		t.Fatal(got, err)
	}
	for _, alter := range []func(*v1.PodSandboxStatus){
		func(s *v1.PodSandboxStatus) { s.Network = nil },
		func(s *v1.PodSandboxStatus) { s.Network.Ip = "10.42.0.24" },
		func(s *v1.PodSandboxStatus) { s.Network.Ip = "127.0.0.1" },
		func(s *v1.PodSandboxStatus) { s.Network.AdditionalIps = []*v1.PodIP{{Ip: "fd42::1"}} },
		func(s *v1.PodSandboxStatus) { s.RuntimeHandler = "runc" },
		func(s *v1.PodSandboxStatus) { s.Metadata.Attempt++ },
		func(s *v1.PodSandboxStatus) { s.Metadata = nil },
		func(s *v1.PodSandboxStatus) { s.Metadata.Name = "new"; s.Labels[podName] = "new" },
		func(s *v1.PodSandboxStatus) { s.Labels[podUID] = "old" },
		func(s *v1.PodSandboxStatus) { s.State = v1.PodSandboxState_SANDBOX_NOTREADY },
		func(s *v1.PodSandboxStatus) { s.Id = testID },
	} {
		f := start()
		f.alter = alter
		if _, err := r.waitingNetwork(t.Context(), f, local); err == nil {
			t.Fatal("changed sandbox accepted")
		}
	}
	f = start()
	f.containers[0].State = v1.ContainerState_CONTAINER_RUNNING
	if _, err := r.waitingNetwork(t.Context(), f, local); err == nil {
		t.Fatal("already running")
	}
}
