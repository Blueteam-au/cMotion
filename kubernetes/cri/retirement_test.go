package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	"google.golang.org/grpc"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type scopeFixture struct {
	*fixture
	boxes      []*v1.PodSandbox
	containers []*v1.Container
	scans      []string
	mutate     func(*scopeFixture)
}

func (s *scopeFixture) Version(ctx context.Context, req *v1.VersionRequest, _ ...grpc.CallOption) (*v1.VersionResponse, error) {
	return s.fixture.Version(ctx, req)
}

func (s *scopeFixture) ListPodSandbox(_ context.Context, req *v1.ListPodSandboxRequest, _ ...grpc.CallOption) (*v1.ListPodSandboxResponse, error) {
	key := ""
	switch f := req.Filter; {
	case f.Id == testSandbox:
		key = "sandbox"
	case f.LabelSelector[podUID] == testUID:
		key = "pods"
	default:
		return nil, errors.New("unexpected Pod query")
	}
	s.scans = append(s.scans, key)
	return &v1.ListPodSandboxResponse{Items: s.boxes}, nil
}

func (s *scopeFixture) ListContainers(_ context.Context, req *v1.ListContainersRequest, _ ...grpc.CallOption) (*v1.ListContainersResponse, error) {
	key := ""
	switch f := req.Filter; {
	case f.Id == testID:
		key = "task"
	case f.PodSandboxId == testSandbox:
		key = "members"
	case f.LabelSelector[podUID] == testUID:
		key = "containers"
	default:
		return nil, errors.New("unexpected task query")
	}
	s.scans = append(s.scans, key)
	if s.mutate != nil {
		s.mutate(s)
	}
	return &v1.ListContainersResponse{Containers: s.containers}, nil
}

func scopeTest(active bool) (request, *scopeFixture) {
	r := request{uid: testUID, id: testID, sandbox: testSandbox, state: "active"}
	box := &v1.PodSandbox{Id: testSandbox, Metadata: &v1.PodSandboxMetadata{Uid: testUID}, Labels: labels(), State: v1.PodSandboxState_SANDBOX_READY}
	c := &v1.Container{Id: testID, PodSandboxId: testSandbox, Metadata: &v1.ContainerMetadata{}, Labels: labels(), State: v1.ContainerState_CONTAINER_RUNNING}
	if !active {
		r.state = "retired"
		box.State = v1.PodSandboxState_SANDBOX_NOTREADY
		c.State = v1.ContainerState_CONTAINER_EXITED
	}
	return r, &scopeFixture{fixture: sample(), boxes: []*v1.PodSandbox{box}, containers: []*v1.Container{c}}
}

func TestRetirementRequiresTwoIndependentViews(t *testing.T) {
	local := func(request) (string, error) { return testID, nil }
	for _, active := range []bool{false, true} {
		r, f := scopeTest(active)
		got, err := r.retirement(context.Background(), f, local)
		const want = "pods sandbox containers members task"
		if err != nil || got.State != r.state || strings.Join(f.scans, " ") != want+" "+want {
			t.Fatal(got, err, f.scans)
		}
		f.boxes, f.containers = nil, nil
		if err = r.scope(context.Background(), f); (err != nil) != active {
			t.Fatal("missing records", active, err)
		}
	}
	for i, change := range []func(*scopeFixture){
		func(f *scopeFixture) { f.boxes[0].Metadata.Attempt++ },
		func(f *scopeFixture) { f.boxes[0].State = v1.PodSandboxState_SANDBOX_READY },
		func(f *scopeFixture) { f.boxes[0].Id = "new" },
		func(f *scopeFixture) { f.boxes = append(f.boxes, f.boxes[0]) },
		func(f *scopeFixture) { f.containers[0].State = v1.ContainerState_CONTAINER_CREATED },
		func(f *scopeFixture) { f.containers[0].State = v1.ContainerState_CONTAINER_UNKNOWN },
		func(f *scopeFixture) { f.containers[0].Metadata.Attempt++ },
		func(f *scopeFixture) { f.containers[0].Labels = nil },
		func(f *scopeFixture) { f.containers[0].Id = "new" },
		func(f *scopeFixture) { f.containers[0].PodSandboxId = "new" },
		func(f *scopeFixture) { f.containers = append(f.containers, f.containers[0]) },
	} {
		r, f := scopeTest(false)
		change(f)
		if err := r.scope(context.Background(), f); !errors.Is(err, errScope) {
			t.Fatal(i, err)
		}
	}
	r, f := scopeTest(false)
	f.mutate = func(s *scopeFixture) {
		if len(s.scans) == 10 {
			s.containers[0].State = v1.ContainerState_CONTAINER_RUNNING
		}
	}
	if _, err := r.retirement(context.Background(), f, local); err == nil {
		t.Fatal("missed restart at the end of the second scan")
	}
	r, f = scopeTest(false)
	n := 0
	if _, err := r.retirement(context.Background(), f, func(request) (string, error) {
		n++
		if n > 2 {
			return testSandbox, nil
		}
		return testID, nil
	}); err == nil {
		t.Fatal("endpoint replacement")
	}
}

func TestCheckWholePodCgroup(t *testing.T) {
	r, _ := scopeTest(true)
	base := "kubepods/burstable/pod" + testUID
	parent, leaf := base+"/cgroup.events", base+"/"+testID+"/cgroup.events"
	on := &fstest.MapFile{Data: []byte("frozen 0\npopulated 1\n")}
	off := &fstest.MapFile{Data: []byte("populated 0\nfrozen 0\n")}
	tree := fstest.MapFS{"cgroup.controllers": {}, parent: on, leaf: on}
	if err := r.checkGroups(tree); err != nil {
		t.Fatal(err)
	}
	r.state = "retired"
	if err := r.checkGroups(tree); err == nil {
		t.Fatal("active")
	}
	delete(tree, leaf)
	if err := r.checkGroups(tree); err == nil {
		t.Fatal("replacement task in original Pod")
	}
	tree[parent] = off
	if err := r.checkGroups(tree); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "populated", "populated 2", "populated 0\npopulated 0"} {
		tree[parent] = &fstest.MapFile{Data: []byte(bad)}
		if err := r.checkGroups(tree); err == nil {
			t.Fatal(bad)
		}
	}
	delete(tree, parent)
	if err := r.checkGroups(tree); err != nil {
		t.Fatal(err)
	}
	delete(tree, "cgroup.controllers")
	if err := r.checkGroups(tree); err == nil {
		t.Fatal("missing cgroup v2")
	}
}

func TestRetirementInput(t *testing.T) {
	args := []string{"retirement", "--pod-uid", testUID, "--container-id", testID, "--sandbox-id", testSandbox, "--state", "active"}
	if r, err := parse(args); err != nil || r.state != "active" {
		t.Fatal(err)
	}
	for _, bad := range [][]string{args[:7], append(args, "--wait-start"), append(args, "--audit-oci"), append(args, "--state", "fake"), append(args, "--sandbox-id", testID)} {
		if _, err := parse(bad); err == nil {
			t.Fatal("unsafe option")
		}
	}
}

func TestWaitingContainer(t *testing.T) {
	args := []string{"retirement", "--pod-uid", testUID, "--container-id", testID, "--sandbox-id", testSandbox, "--state", "waiting"}
	r, err := parse(args)
	if err != nil {
		t.Fatal(err)
	}
	_, f := scopeTest(true)
	ctx := t.Context()
	if r.scope(ctx, f) == nil {
		t.Fatal("running task")
	}
	f.containers[0].State = v1.ContainerState_CONTAINER_CREATED
	sample, err := r.retirement(ctx, f, func(request) (string, error) { return testID, nil })
	if err != nil || sample.State != "waiting" {
		t.Fatal(err)
	}
	for i, mutate := range []func(*scopeFixture){
		func(f *scopeFixture) { f.containers = nil },
		func(f *scopeFixture) { f.containers = append(f.containers, f.containers[0]) },
		func(f *scopeFixture) { f.boxes = nil },
		func(f *scopeFixture) { f.boxes[0].State = v1.PodSandboxState_SANDBOX_NOTREADY },
		func(f *scopeFixture) { f.containers[0].State = v1.ContainerState_CONTAINER_EXITED },
		func(f *scopeFixture) { f.containers[0].Metadata.Attempt = 1 },
	} {
		_, f := scopeTest(true)
		f.containers[0].State = v1.ContainerState_CONTAINER_CREATED
		mutate(f)
		if r.scope(ctx, f) == nil {
			t.Fatal("unconfirmed waiting task", i)
		}
	}
	base := "kubepods/burstable/pod" + testUID
	on := &fstest.MapFile{Data: []byte("populated 1\n")}
	tree := fstest.MapFS{"cgroup.controllers": {}, base + "/cgroup.events": on}
	if err := r.checkGroups(tree); err != nil {
		t.Fatal(err)
	}
	tree[base+"/"+testID+"/cgroup.events"] = on
	if r.checkGroups(tree) == nil {
		t.Fatal("populated application leaf")
	}
	delete(tree, base+"/"+testID+"/cgroup.events")
	delete(tree, base+"/cgroup.events")
	if r.checkGroups(tree) == nil {
		t.Fatal("no sandbox cgroup")
	}
}
