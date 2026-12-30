package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

type inventoryClient struct {
	*scopeFixture
	status *v1.RuntimeStatus
	events []string
	update func(*inventoryClient)
}

func (s *inventoryClient) Status(_ context.Context, req *v1.StatusRequest, _ ...grpc.CallOption) (*v1.StatusResponse, error) {
	s.events = append(s.events, "status")
	if req.Verbose {
		return nil, errors.New("unexpected verbose query")
	}
	return &v1.StatusResponse{Status: s.status}, nil
}

func (s *inventoryClient) ListPodSandbox(_ context.Context, req *v1.ListPodSandboxRequest, _ ...grpc.CallOption) (*v1.ListPodSandboxResponse, error) {
	s.events = append(s.events, "boxes")
	if req.Filter != nil {
		return nil, errors.New("unwanted filter")
	}
	if len(s.events) == 4 && s.update != nil {
		s.update(s)
	}
	return &v1.ListPodSandboxResponse{Items: s.boxes}, nil
}

func (s *inventoryClient) ListContainers(_ context.Context, req *v1.ListContainersRequest, _ ...grpc.CallOption) (*v1.ListContainersResponse, error) {
	s.events = append(s.events, "tasks")
	if req.Filter != nil {
		return nil, errors.New("unwanted filter")
	}
	return &v1.ListContainersResponse{Containers: s.containers}, nil
}

func baselineInventory() *inventoryClient {
	f := sample()
	box := &v1.PodSandbox{Id: testSandbox, Metadata: f.box.Status.Metadata, Labels: labels(), State: v1.PodSandboxState_SANDBOX_READY}
	task := &v1.Container{Id: testID, PodSandboxId: testSandbox, Metadata: f.task.Status.Metadata, Labels: labels(), State: v1.ContainerState_CONTAINER_RUNNING}
	return &inventoryClient{scopeFixture: &scopeFixture{fixture: f, boxes: []*v1.PodSandbox{box}, containers: []*v1.Container{task}},
		status: &v1.RuntimeStatus{Conditions: []*v1.RuntimeCondition{{Type: "NetworkReady", Status: true}, {Type: "RuntimeReady", Status: true}}}}
}

const boot = "11111111-bbbb-bbbb-bbbb-bbbbbbbbbbbb"

func stableBoot() (string, error) { return boot, nil }

func TestInventoryEvidence(t *testing.T) {
	r, err := parse([]string{"inventory", "--node", "worker-b", "--node-uid", testUID})
	if err != nil {
		t.Fatal(err)
	}
	s := baselineInventory()
	got, err := r.inventory(t.Context(), s, stableBoot)
	if err != nil || strings.Join(s.events, "-") != "status-boxes-tasks-boxes-tasks-status" {
		t.Fatal(err, s.events)
	}
	if len(got.Containers) != 1 || len(got.Sandboxes) != 1 || got.Containers[0].Pod != got.Sandboxes[0].Pod ||
		got.Containers[0].ID != cristatus.RuntimeKey(testID) || got.Containers[0].Sandbox != got.Sandboxes[0].ID {
		t.Fatal("runtime observation omitted an identity")
	}
	data, _ := json.Marshal(got)
	for _, secret := range []string{"secret", "sales", "existing-0", testID, testSandbox, boot} {
		if bytes.Contains(data, []byte(secret)) {
			t.Fatal("unnecessary private fields")
		}
	}
	again, err := cristatus.ReadInventory(bytes.NewReader(data))
	if err != nil || !again.Matches("worker-b", testUID, boot, "containerd://2.1.4-k3s2", time.Now()) {
		t.Fatal(err)
	}
	for _, extra := range [][]string{{"--pod-uid", testUID}, {"--container-id", testID}, {"--wait-start"}, {"--socket", "/tmp/x"}, {"extra"}} {
		if _, err := parse(append([]string{"inventory", "--node", "worker-b", "--node-uid", testUID}, extra...)); err == nil {
			t.Fatal("accepted unrelated option")
		}
	}
	for _, args := range [][]string{{"inventory"}, {"inventory", "--node", "worker-b"}, {"inventory", "--node", "bad/name", "--node-uid", testUID}} {
		if _, err := parse(args); err == nil {
			t.Fatal("missing worker identity")
		}
	}
}

func TestInventoryInconsistent(t *testing.T) {
	r := request{node: "worker-b", nodeUID: testUID}
	for i, change := range []func(*inventoryClient){
		func(s *inventoryClient) { s.containers[0].State = v1.ContainerState_CONTAINER_CREATED },
		func(s *inventoryClient) { s.containers[0].Metadata.Attempt++ },
		func(s *inventoryClient) { s.containers[0].PodSandboxId = testID },
		func(s *inventoryClient) { s.containers = nil },
		func(s *inventoryClient) { s.boxes[0].State = v1.PodSandboxState_SANDBOX_NOTREADY },
		func(s *inventoryClient) { s.boxes[0].Labels[podName] = "different" },
		func(s *inventoryClient) { s.boxes = nil },
		func(s *inventoryClient) { s.status.Conditions[0].Status = false },
		func(s *inventoryClient) { s.version.RuntimeVersion = "1.2.3" },
		func(s *inventoryClient) { s.status.Conditions = append(s.status.Conditions, s.status.Conditions[0]) },
	} {
		s := baselineInventory()
		s.update = change
		if _, err := r.inventory(t.Context(), s, stableBoot); err == nil {
			t.Fatal("unstable sample", i)
		}
	}
	var reads int
	if _, err := r.inventory(t.Context(), baselineInventory(), func() (string, error) {
		reads++
		if reads == 1 {
			return boot, nil
		}
		return testUID, nil
	}); err == nil {
		t.Fatal("boot changed")
	}
}
