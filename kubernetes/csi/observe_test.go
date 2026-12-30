package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
)

// No mutating RPCs are implemented. Exercise the real client and protobuf
// serialization over an isolated in-process gRPC server.
type fakeDriver struct {
	csi.UnimplementedIdentityServer
	csi.UnimplementedControllerServer
	csi.UnimplementedNodeServer
	fault   string
	reads   int
	queries int
}

func (f *fakeDriver) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	if f.fault == "error" {
		return nil, errors.New("private backend detail")
	}
	if f.fault == "unready" {
		return &csi.ProbeResponse{Ready: wrapperspb.Bool(false)}, nil
	}
	return &csi.ProbeResponse{}, nil
}
func (f *fakeDriver) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	r := &csi.GetPluginInfoResponse{Name: "test.csi", VendorVersion: "private version", Manifest: map[string]string{"private": "metadata"}}
	if f.fault == "driver" {
		r.Name = "other.csi"
	}
	if f.fault == "version" {
		r.VendorVersion = ""
	}
	return r, nil
}
func (f *fakeDriver) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	r := &csi.GetPluginCapabilitiesResponse{}
	for _, kind := range []csi.PluginCapability_Service_Type{csi.PluginCapability_Service_CONTROLLER_SERVICE, csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS} {
		if f.fault == "nocaps" {
			break
		}
		svc := &csi.PluginCapability_Service_{Service: &csi.PluginCapability_Service{Type: kind}}
		r.Capabilities = append(r.Capabilities, &csi.PluginCapability{Type: svc})
	}
	return r, nil
}
func (f *fakeDriver) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	f.reads++
	r := &csi.NodeGetInfoResponse{NodeId: "private-a", MaxVolumesPerNode: 12, AccessibleTopology: &csi.Topology{Segments: map[string]string{"rack": "private rack"}}}
	switch f.fault {
	case "changed":
		if f.reads > 1 {
			r.NodeId = "private-b"
		}
	case "limit":
		r.MaxVolumesPerNode = -1
	case "empty":
		r.NodeId = ""
	case "topology":
		r.AccessibleTopology.Segments["rack"] = ""
	}
	return r, nil
}
func (f *fakeDriver) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	cap := &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME}}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: []*csi.NodeServiceCapability{{Type: cap}}}, nil
}
func (f *fakeDriver) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	r := &csi.ControllerGetCapabilitiesResponse{}
	for _, kind := range []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME, csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_CLONE_VOLUME, csi.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
		csi.ControllerServiceCapability_RPC_VOLUME_CONDITION, csi.ControllerServiceCapability_RPC_GET_VOLUME,
		csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES,
	} {
		if f.fault == "no-get" && kind == csi.ControllerServiceCapability_RPC_GET_VOLUME ||
			f.fault == "no-list" && kind == csi.ControllerServiceCapability_RPC_LIST_VOLUMES_PUBLISHED_NODES {
			continue
		}
		r.Capabilities = append(r.Capabilities, &csi.ControllerServiceCapability{Type: &csi.ControllerServiceCapability_Rpc{
			Rpc: &csi.ControllerServiceCapability_RPC{Type: kind}}})
	}
	return r, nil
}
func (f *fakeDriver) ControllerGetVolume(_ context.Context, q *csi.ControllerGetVolumeRequest) (*csi.ControllerGetVolumeResponse, error) {
	f.queries++
	r := &csi.ControllerGetVolumeResponse{Volume: &csi.Volume{VolumeId: q.VolumeId, CapacityBytes: 1 << 30, VolumeContext: map[string]string{"secret": "private"}},
		Status: &csi.ControllerGetVolumeResponse_VolumeStatus{PublishedNodeIds: []string{"private-a"},
			VolumeCondition: &csi.VolumeCondition{Message: "private status"}}}
	switch f.fault {
	case "negative":
		r.Volume.CapacityBytes = -1
	case "growing":
		r.Volume.CapacityBytes += int64(f.queries)
	case "wrong":
		r.Volume.VolumeId = "unrequested"
	case "missing":
		r.Status = nil
	case "condition":
		r.Status.VolumeCondition = nil
	case "duplicate":
		r.Status.PublishedNodeIds = append(r.Status.PublishedNodeIds, "private-a")
	case "flap":
		r.Status.VolumeCondition.Abnormal = f.queries > 1
	}
	return r, nil
}

func connection(t *testing.T, f *fakeDriver) *grpc.ClientConn {
	t.Helper()
	l := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	csi.RegisterIdentityServer(srv, f)
	csi.RegisterNodeServer(srv, f)
	csi.RegisterControllerServer(srv, f)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	cc, err := grpc.NewClient("passthrough:///test", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return l.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func TestObserve(t *testing.T) {
	for _, node := range []bool{true, false} {
		r := request{driver: "test.csi"}
		if node {
			r.node = "worker-a"
		} else {
			r.handles = []string{"private-1", "private-2"}
		}
		f := new(fakeDriver)
		receipt, err := r.observe(t.Context(), connection(t, f))
		if err != nil || !receipt.Fresh(time.Now()) {
			t.Fatal(receipt, err)
		}
		if node {
			n := receipt.Node
			if n == nil || n.ID != csistatus.NodeID("private-a") || n.Topology != csistatus.Topology(map[string]string{"rack": "private rack"}) ||
				!n.Stage || n.Limit != 12 || receipt.Controller != nil || f.reads != 2 || f.queries != 0 {
				t.Fatal(n)
			}
		} else {
			c := receipt.Controller
			if c == nil || len(c.Publications) != 2 || !c.Publish || !c.Snapshots || !c.Clone || !c.SingleNodeMultiWriter ||
				c.Publications[1].CapacityBytes != 1<<30 || c.Publications[1].Volume != csistatus.VolumeID("private-2") || c.Publications[1].Nodes[0] != csistatus.NodeID("private-a") ||
				receipt.Node != nil || f.queries != 4 || f.reads != 0 {
				t.Fatal(c)
			}
		}
		wire, _ := json.Marshal(receipt)
		if strings.Contains(string(wire), "private") {
			t.Fatal("leaked private data")
		}
		if _, err := csistatus.Read(strings.NewReader(string(wire))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRefuse(t *testing.T) {
	for _, fault := range []string{"error", "unready", "driver", "version", "nocaps", "changed", "limit", "empty", "topology",
		"no-get", "no-list", "negative", "growing", "wrong", "missing", "condition", "duplicate", "flap", "controller-nocaps"} {
		t.Run(fault, func(t *testing.T) {
			r := request{driver: "test.csi", node: "worker-a"}
			switch fault {
			case "no-get", "no-list", "negative", "growing", "wrong", "missing", "condition", "duplicate", "flap", "controller-nocaps":
				r.node = ""
				r.handles = []string{"private-volume"}
			}
			f := &fakeDriver{fault: strings.TrimPrefix(fault, "controller-")}
			got, err := r.observe(t.Context(), connection(t, f))
			if err == nil || strings.Contains(err.Error(), "private") || got.Schema != "" ||
				(fault == "no-list" || fault == "no-get") && f.queries > 0 {
				t.Fatal(got, err)
			}
		})
	}
	f := &fakeDriver{fault: "no-get"}
	if _, err := (request{driver: "test.csi"}).observe(t.Context(), connection(t, f)); err != nil || f.queries != 0 {
		t.Fatal(err)
	}
}

func TestLocalOnly(t *testing.T) {
	for _, line := range []string{"node --node worker-a --driver nfs.csi.k8s.io --socket /var/lib/kubelet/plugins/csi-nfsplugin/csi.sock",
		"node --driver nfs.csi --node a", "controller --driver a --volume-ids", "controller --driver a --socket /csi/csi.sock"} {
		if _, err := parse(strings.Fields(line), strings.NewReader("vol1\nvol2\n")); err != nil {
			t.Fatal(line, err)
		}
	}
	for _, line := range []string{"", "create", "node --driver a", "controller --driver ../a", "controller --driver A",
		"controller --driver a --socket tcp://localhost", "controller --driver a --socket /var/lib/kubelet/plugins/../csi.sock",
		"controller --driver a --socket /tmp/csi.sock", "node --node a --driver nfs --volume-ids", "controller --driver a --node worker"} {
		if _, err := parse(strings.Fields(line), strings.NewReader("secret")); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal(line)
		}
	}
	for _, val := range []string{"", "\n", "hidden\nhidden", "hidden\n\n", "a\x00", strings.Repeat("a", 1025), strings.Repeat("b", 128<<10) + "\n"} {
		if _, err := parse(strings.Fields("controller --driver test.csi --volume-ids"), strings.NewReader(val)); err == nil {
			t.Fatal("bad volume selection")
		}
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "regular")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := socket(file); err == nil {
		t.Fatal("accepted file")
	}
	// Keep the path below the Unix socket name limit on macOS.
	root, err := os.MkdirTemp("/tmp", "cmcsi-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "sock")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := socket(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	if _, err := socket(filepath.Join(root, "alias")); err == nil {
		t.Fatal("accepted symlink")
	}
}
