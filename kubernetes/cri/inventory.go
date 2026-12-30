package main

import (
	"cmp"
	"context"
	"errors"
	"os"
	"runtime"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

var errInventory = errors.New("source CRI inventory is incomplete, unstable or unavailable")

type inventoryObserver interface {
	scopeObserver
	Status(context.Context, *v1.StatusRequest, ...grpc.CallOption) (*v1.StatusResponse, error)
}

func bootID() (string, error) {
	if runtime.GOOS != "linux" {
		return "", errInventory
	}
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", errInventory
	}
	return strings.TrimSpace(string(data)), nil
}

func readyVersion(ctx context.Context, c inventoryObserver) (string, error) {
	ver, err := c.Version(ctx, &v1.VersionRequest{Version: "0.1.0"})
	if err != nil || ver.GetRuntimeName() != "containerd" || ver.RuntimeApiVersion != "v1" || ver.RuntimeVersion == "" {
		return "", errInventory
	}
	reply, err := c.Status(ctx, &v1.StatusRequest{})
	if err != nil || reply.GetStatus() == nil {
		return "", errInventory
	}
	ready := map[string]bool{}
	for _, condition := range reply.Status.Conditions {
		if condition == nil {
			return "", errInventory
		}
		switch condition.Type {
		case "RuntimeReady", "NetworkReady":
			if !condition.Status || ready[condition.Type] {
				return "", errInventory
			}
			ready[condition.Type] = true
		}
	}
	if len(ready) != 2 {
		return "", errInventory
	}
	return ver.RuntimeVersion, nil
}

func inventorySample(ctx context.Context, c inventoryObserver) (cristatus.Objects, error) {
	var objects cristatus.Objects
	boxes, err := c.ListPodSandbox(ctx, &v1.ListPodSandboxRequest{})
	if err != nil || boxes == nil || len(boxes.Items) > 4096 {
		return objects, errInventory
	}
	objects.Sandboxes = make([]cristatus.SandboxRef, 0, len(boxes.Items))
	for _, box := range boxes.Items {
		m := box.GetMetadata()
		if m == nil || box.State != v1.PodSandboxState_SANDBOX_READY && box.State != v1.PodSandboxState_SANDBOX_NOTREADY ||
			box.Labels[podUID] != m.Uid || box.Labels[podName] != m.Name ||
			box.Labels[podNamespace] != m.Namespace {
			return objects, errInventory
		}
		objects.Sandboxes = append(objects.Sandboxes, cristatus.SandboxRef{ID: cristatus.RuntimeKey(box.Id),
			Pod: cristatus.PodKey(m.Uid, m.Namespace, m.Name), Attempt: m.Attempt, Ready: box.State == v1.PodSandboxState_SANDBOX_READY})
	}
	tasks, err := c.ListContainers(ctx, &v1.ListContainersRequest{})
	if err != nil || tasks == nil || len(tasks.Containers) > 16384 {
		return objects, errInventory
	}
	objects.Containers = make([]cristatus.ContainerRef, 0, len(tasks.Containers))
	for _, task := range tasks.Containers {
		m := task.GetMetadata()
		if m == nil || task.Labels[containerName] != m.Name {
			return objects, errInventory
		}
		state := ""
		switch task.State {
		case v1.ContainerState_CONTAINER_CREATED:
			state = "created"
		case v1.ContainerState_CONTAINER_RUNNING:
			state = "running"
		case v1.ContainerState_CONTAINER_EXITED:
			state = "exited"
		case v1.ContainerState_CONTAINER_UNKNOWN:
			state = "unknown"
		default:
			return objects, errInventory
		}
		meta := task.Labels
		objects.Containers = append(objects.Containers, cristatus.ContainerRef{ID: cristatus.RuntimeKey(task.Id),
			Pod:     cristatus.PodKey(meta[podUID], meta[podNamespace], meta[podName]),
			Sandbox: cristatus.RuntimeKey(task.PodSandboxId), Container: cristatus.ContainerKey(m.Name), Attempt: m.Attempt, State: state})
	}
	slices.SortFunc(objects.Sandboxes, func(a, b cristatus.SandboxRef) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(objects.Containers, func(a, b cristatus.ContainerRef) int { return cmp.Compare(a.ID, b.ID) })
	return objects, nil
}

// CRI does not provide a joint revision for the sandbox and container
// stores. Fail on change instead of taking a union or filtering orphans.
func (r request) inventory(ctx context.Context, c inventoryObserver, boot func() (string, error)) (cristatus.Inventory, error) {
	var empty cristatus.Inventory
	start := time.Now()
	before, err := boot()
	if err != nil {
		return empty, errInventory
	}
	version, err := readyVersion(ctx, c)
	if err != nil {
		return empty, errInventory
	}
	a, err := inventorySample(ctx, c)
	if err != nil {
		return empty, errInventory
	}
	b, err := inventorySample(ctx, c)
	if err != nil || !slices.Equal(a.Containers, b.Containers) || !slices.Equal(a.Sandboxes, b.Sandboxes) {
		return empty, errInventory
	}
	last, err := readyVersion(ctx, c)
	if err != nil || last != version {
		return empty, errInventory
	}
	after, err := boot()
	if err != nil || before != after || ctx.Err() != nil {
		return empty, errInventory
	}
	return cristatus.NewInventory(r.node, r.nodeUID, before, version, a, start)
}
