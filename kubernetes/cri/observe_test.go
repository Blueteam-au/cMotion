package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus/testfixture"
)

const testUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

var testID = strings.Repeat("a", 64)
var testSandbox = strings.Repeat("b", 64)
var testInfo = `{"sandboxID":"` + testSandbox + `","pid":902,"runtimeType":"io.containerd.runc.v2","removing":false,"runtimeSpec":{"process":{"env":["hidden=secret"]}}}`

type fixture struct {
	v1.UnimplementedRuntimeServiceServer
	version *v1.VersionResponse
	task    *v1.ContainerStatusResponse
	box     *v1.PodSandboxStatusResponse
	stats   *v1.ContainerStatsResponse
	reads   int
	update  func(*fixture)
}

func labels() map[string]string {
	return map[string]string{podUID: testUID, podName: "existing-0", podNamespace: "sales", containerName: "db", "hidden": "secret"}
}

func sample() *fixture {
	return &fixture{
		version: &v1.VersionResponse{RuntimeName: "containerd", RuntimeApiVersion: "v1", RuntimeVersion: "v2.1.4-k3s2"},
		task: &v1.ContainerStatusResponse{Info: map[string]string{"info": testInfo}, Status: &v1.ContainerStatus{
			Id: testID, Metadata: &v1.ContainerMetadata{Name: "db"}, Labels: labels(), StartedAt: 1798588665123456789,
			State: v1.ContainerState_CONTAINER_RUNNING, ImageRef: "example.org/project/db@sha256:" + testID,
		}},
		box: &v1.PodSandboxStatusResponse{Status: &v1.PodSandboxStatus{Id: testSandbox, RuntimeHandler: "cmotion",
			Metadata: &v1.PodSandboxMetadata{Uid: testUID, Name: "existing-0", Namespace: "sales"},
			State:    v1.PodSandboxState_SANDBOX_READY, Network: &v1.PodSandboxNetworkStatus{Ip: "10.42.0.23"}}},
		stats: &v1.ContainerStatsResponse{Stats: &v1.ContainerStats{
			Attributes: &v1.ContainerAttributes{Id: testID, Labels: labels()},
			Cpu:        &v1.CpuUsage{UsageCoreNanoSeconds: &v1.UInt64Value{Value: 101}},
			Memory:     &v1.MemoryUsage{WorkingSetBytes: &v1.UInt64Value{Value: 4096}},
		}},
	}
}

func (f *fixture) Version(context.Context, *v1.VersionRequest) (*v1.VersionResponse, error) {
	return f.version, nil
}
func (f *fixture) ContainerStatus(_ context.Context, r *v1.ContainerStatusRequest) (*v1.ContainerStatusResponse, error) {
	if !r.Verbose || r.ContainerId != testID || f.task == nil {
		return nil, errors.New("secret")
	}
	f.reads++
	if f.update != nil {
		f.update(f)
	}
	return f.task, nil
}
func (f *fixture) PodSandboxStatus(_ context.Context, r *v1.PodSandboxStatusRequest) (*v1.PodSandboxStatusResponse, error) {
	if r.PodSandboxId != testSandbox || r.Verbose {
		return nil, errors.New("secret")
	}
	return f.box, nil
}
func (f *fixture) ContainerStats(_ context.Context, r *v1.ContainerStatsRequest) (*v1.ContainerStatsResponse, error) {
	if r.ContainerId != testID {
		return nil, errors.New("secret")
	}
	return f.stats, nil
}

func (f *fixture) client(t *testing.T) v1.RuntimeServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 18)
	server := grpc.NewServer()
	v1.RegisterRuntimeServiceServer(server, f)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	cc, err := grpc.NewClient("passthrough:///local", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })
	return v1.NewRuntimeServiceClient(cc)
}

func inspectFixture(t *testing.T, f *fixture, wait bool) (cristatus.Receipt, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	return (request{uid: testUID, id: testID, wait: wait}).inspect(ctx, f.client(t))
}

func TestExistingAndStarting(t *testing.T) {
	for _, wait := range []bool{false, true} {
		f := sample()
		if wait {
			f.update = func(f *fixture) {
				if f.reads == 1 {
					f.task.Status.State = v1.ContainerState_CONTAINER_CREATED
				} else {
					f.task.Status.State = v1.ContainerState_CONTAINER_RUNNING
				}
			}
		} else {
			f.box.Status.RuntimeHandler = ""
			f.task.Status.Metadata.Attempt = 1 // inspect an already restarted task without authorizing it
		}
		got, err := inspectFixture(t, f, wait)
		if err != nil || !got.Valid() || got.PID != 902 || got.UID != testUID || got.Sandbox != testSandbox ||
			got.CPUNs != 101 || got.MemoryBytes != 4096 || got.Namespace != "sales" || got.IP != "10.42.0.23" ||
			wait != (got.Handler == "cmotion") || wait != (got.Attempt == 0) {
			t.Fatal(got, err)
		}
		b, err := json.Marshal(got)
		var decoded cristatus.Receipt
		if err != nil || strings.Contains(string(b), "secret") || json.Unmarshal(b, &decoded) != nil || decoded != got ||
			!strings.Contains(string(b), `"startedAt":"1798588665123456789"`) {
			t.Fatal("unredacted or lossy receipt")
		}
	}
}

func TestRejectStaleOrIncomplete(t *testing.T) {
	for name, change := range map[string]func(*fixture){
		"runtime":         func(f *fixture) { f.version.RuntimeName = "other" },
		"api":             func(f *fixture) { f.version.RuntimeApiVersion = "v1alpha2" },
		"error":           func(f *fixture) { f.task = nil },
		"container":       func(f *fixture) { f.task.Status.Id = testSandbox },
		"pod":             func(f *fixture) { f.task.Status.Labels[podUID] = "foreign" },
		"metadata":        func(f *fixture) { f.task.Status.Metadata = nil },
		"created":         func(f *fixture) { f.task.Status.State = v1.ContainerState_CONTAINER_CREATED },
		"finished":        func(f *fixture) { f.task.Status.FinishedAt = 1 },
		"info":            func(f *fixture) { f.task.Info = nil },
		"removing":        func(f *fixture) { f.task.Info["info"] = strings.Replace(testInfo, "false", "true", 1) },
		"pid":             func(f *fixture) { f.task.Info["info"] = strings.Replace(testInfo, "902", "1", 1) },
		"shim":            func(f *fixture) { f.task.Info["info"] = strings.Replace(testInfo, "runc.v2", "other", 1) },
		"image":           func(f *fixture) { f.task.Status.ImageRef = "db:latest" },
		"sandbox":         func(f *fixture) { f.box.Status.Id = testID },
		"sandboxState":    func(f *fixture) { f.box.Status.State = v1.PodSandboxState_SANDBOX_NOTREADY },
		"sandboxUID":      func(f *fixture) { f.box.Status.Metadata.Uid = "another" },
		"sandboxMetadata": func(f *fixture) { f.box.Status.Metadata = nil },
		"namespace":       func(f *fixture) { f.box.Status.Metadata.Namespace = "other" },
		"network":         func(f *fixture) { f.box.Status.Network = nil },
		"address":         func(f *fixture) { f.box.Status.Network.Ip = "127.0.0.1" },
		"stats":           func(f *fixture) { f.stats.Stats = nil },
		"foreignStats":    func(f *fixture) { f.stats.Stats.Attributes.Id = testSandbox },
		"labels":          func(f *fixture) { delete(f.stats.Stats.Attributes.Labels, containerName) },
		"memory":          func(f *fixture) { f.stats.Stats.Memory = nil },
		"cpu":             func(f *fixture) { f.stats.Stats.Cpu.UsageCoreNanoSeconds.Value = 1 << 63 },
		"restarted":       func(f *fixture) { f.update = func(f *fixture) { f.task.Status.StartedAt++ } },
		"pidChanged": func(f *fixture) {
			f.update = func(f *fixture) {
				if f.reads > 1 {
					f.task.Info["info"] = strings.Replace(testInfo, "902", "903", 1)
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := sample()
			change(f)
			got, err := inspectFixture(t, f, false)
			if err == nil || strings.Contains(err.Error(), "secret") || got != (cristatus.Receipt{}) {
				t.Fatal("unexpected receipt or diagnostic", got, err)
			}
		})
	}
}

func TestOnlyLocalRead(t *testing.T) {
	args := []string{"inspect", "--container-id", "containerd://" + testID, "--pod-uid", testUID}
	r, err := parse(args)
	if err != nil || r.id != testID || r.socket != containerdSocket {
		t.Fatal(r, err)
	}
	if _, err := parse(append(args, "--socket", k3sSocket, "--wait-start")); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]string{nil, {"restore"}, args[:3], append(args, "cmd"), append(args, "--socket", "/tmp/another.sock"),
		append(args, "--socket", "tcp://worker:1234"), append(args, "--container-id", "prefix"), append(args, "--pod-uid", "../../uid")} {
		if _, err := parse(bad); err == nil {
			t.Fatal("accepted unsafe command")
		}
	}
}

func TestStableStoredSpec(t *testing.T) {
	r, err := parse([]string{"inspect", "--audit-oci", "--pod-uid", testUID, "--container-id", testID})
	if err != nil || !r.auditOCI {
		t.Fatal("missing OCI audit flag", err)
	}
	baseline := sample()
	id, err := inspectFixture(t, baseline, false)
	if err != nil {
		t.Fatal(err)
	}
	plain, _ := json.Marshal(id)
	if strings.Contains(string(plain), `"oci":`) {
		t.Fatal("optional layout in default output")
	}
	spec := testfixture.Spec(id.Target())
	info := strings.Replace(testInfo, `{"process":{"env":["hidden=secret"]}}`, spec, 1)
	f := sample()
	f.task.Info["info"] = info
	got, err := r.inspect(t.Context(), f.client(t))
	if err != nil || !got.Valid() || got.Identity != id.Identity || !got.OCI.Fresh(time.Now()) || f.reads != 2 || got.OCI.SandboxMounts != 5 {
		t.Fatal("OCI observations missing or inconsistent", err)
	}
	body, _ := json.Marshal(got)
	for _, secret := range []string{"private-", "secret", "hidden", "/var", "/proc", "runtimeSpec", "annotation", "args"} {
		if strings.Contains(string(body), secret) {
			t.Fatal("leak from verbose status")
		}
	}
	rows, err := cristatus.Read(strings.NewReader(string(body)))
	if err != nil || len(rows) != 1 || rows[0] != got {
		t.Fatal("round trip", err)
	}
	for _, change := range []string{
		strings.Replace(string(body), `"hooks":false,`, "", 1),
		strings.Replace(string(body), `"seccomp":true`, `"seccomp":false`, 1),
		strings.Replace(string(body), `"oci":`, `"oci":null,"oci":`, 1),
		strings.Replace(string(body), `"oci":`, `"OCI":`, 1),
		strings.Replace(string(body), testID, strings.Repeat("c", 64), 1),
		strings.Replace(string(body), "1798588665123456789", "1798588665123456780", 1),
	} {
		if _, err := cristatus.Read(strings.NewReader(change)); err == nil {
			t.Fatal("altered layout observation accepted")
		}
	}
	for name, change := range map[string]string{
		"missing":             strings.Replace(info, "runtimeSpec", "config", 1),
		"incomplete":          testInfo,
		"different-owner":     strings.Replace(info, "sales", "other", 1),
		"changed-environment": strings.Replace(info, "hidden=secret", "hidden=changed", 1),
		"changed-command":     strings.Replace(info, "private-command", "new-command", 1),
		"changed-annotation":  strings.Replace(info, "private-annotation", "new-annotation", 1),
	} {
		t.Run(name, func(t *testing.T) {
			bad := sample()
			bad.task.Info["info"] = info
			bad.update = func(f *fixture) {
				if f.reads == 2 || name == "different-owner" || name == "incomplete" {
					f.task.Info["info"] = change
				}
			}
			out, err := r.inspect(t.Context(), bad.client(t))
			if err == nil || strings.Contains(err.Error(), "secret") || out != (cristatus.Receipt{}) {
				t.Fatal("changed observations accepted", err)
			}
		})
	}
}
