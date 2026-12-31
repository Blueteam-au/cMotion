// Command cmotion-cri observes a selected Kubernetes task or Pod on a local
// containerd CRI socket. It has no mutating RPCs and accepts no remote endpoint.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	v1 "k8s.io/cri-api/pkg/apis/runtime/v1"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

const (
	containerdSocket = "/run/containerd/containerd.sock"
	k3sSocket        = "/run/k3s/containerd/containerd.sock"
	usage            = "usage: cmotion-cri inspect --pod-uid UID --container-id ID [--socket /run/containerd/containerd.sock|/run/k3s/containerd/containerd.sock] [--wait-start] [--audit-oci] [--audit-execution]\n       cmotion-cri compare-execution --pod-uid UID --container-id ID --source-uid UID --source-container-id ID [--source-local-pv NAME --target-local-pv NAME] [--socket PATH] < source.json\n       cmotion-cri retirement --state active|waiting|retired [--include-network] --pod-uid UID --container-id ID --sandbox-id ID [--socket PATH]\n       cmotion-cri inventory --node NAME --node-uid UID [--socket PATH]"
)

type request struct {
	local                                   localRetarget
	node, nodeUID                           string
	sourceUID, sourceID                     string
	socket, uid, id, sandbox, state         string
	wait, auditOCI, auditExecution, network bool
}

func parse(args []string) (request, error) {
	var r request
	f := flag.NewFlagSet("inspect", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	if len(args) > 0 && args[0] == "inventory" {
		f.StringVar(&r.node, "node", "", "source worker")
		f.StringVar(&r.nodeUID, "node-uid", "", "source worker UID")
	} else {
		f.StringVar(&r.uid, "pod-uid", "", "Kubernetes Pod UID")
		f.StringVar(&r.id, "container-id", "", "complete containerd ID")
	}
	f.StringVar(&r.socket, "socket", containerdSocket, "local socket")
	if len(args) == 0 {
		return request{}, errors.New(usage)
	}
	switch args[0] {
	case "inventory":
	case "inspect":
		f.BoolVar(&r.auditOCI, "audit-oci", false, "compare the stored containerd OCI specification twice and include private layout evidence")
		f.BoolVar(&r.auditExecution, "audit-execution", false, "include a private double-sampled process layout and OCI audit")
		f.BoolVar(&r.wait, "wait-start", false, "briefly await the exact created container")
	case "compare-execution":
		f.StringVar(&r.local.source, "source-local-pv", "", "expected existing lab local PV at /data")
		f.StringVar(&r.local.target, "target-local-pv", "", "expected replacement lab local PV at /data")
		f.StringVar(&r.sourceUID, "source-uid", "", "original Pod UID")
		f.StringVar(&r.sourceID, "source-container-id", "", "original containerd ID")
		r.auditExecution = true
	case "retirement":
		f.BoolVar(&r.network, "include-network", false, "also verify the waiting sandbox address")
		f.StringVar(&r.sandbox, "sandbox-id", "", "complete Pod sandbox ID")
		f.StringVar(&r.state, "state", "", "active, waiting or retired")
	default:
		return request{}, errors.New(usage)
	}
	if f.Parse(args[1:]) != nil || f.NArg() != 0 {
		return request{}, errors.New(usage)
	}
	r.auditOCI = r.auditOCI || r.auditExecution
	r.id = strings.TrimPrefix(r.id, "containerd://")
	if r.socket != containerdSocket && r.socket != k3sSocket {
		return request{}, errors.New(usage)
	}
	if args[0] == "inventory" {
		if !cristatus.InventoryWorker(r.node, r.nodeUID) {
			return request{}, errors.New(usage)
		}
		return r, nil
	}
	if !cristatus.Target(r.uid, r.id) {
		return request{}, errors.New(usage)
	}
	if args[0] == "compare-execution" {
		seen := 0
		f.Visit(func(v *flag.Flag) {
			if v.Name == "source-local-pv" || v.Name == "target-local-pv" {
				seen++
			}
		})
		if seen != 0 && (seen != 2 || !r.local.valid()) {
			return request{}, errors.New(usage)
		}
		r.sourceID = strings.TrimPrefix(r.sourceID, "containerd://")
		if !cristatus.Target(r.sourceUID, r.sourceID) || r.sourceUID == r.uid || r.sourceID == r.id {
			return request{}, errors.New(usage)
		}
	}
	if args[0] == "retirement" && (r.network && r.state != "waiting" || !cristatus.Target(r.uid, r.sandbox) || r.id == r.sandbox || r.state != "active" && r.state != "retired" && r.state != "waiting") {
		return request{}, errors.New(usage)
	}
	return r, nil
}

func run(args []string, in io.Reader, out io.Writer) error {
	r, err := parse(args)
	if err != nil {
		return err
	}
	var source cristatus.Receipt
	if r.sourceUID != "" {
		source, err = r.priorExecution(in, time.Now())
		if err != nil {
			return err
		}
	}
	// The two fixed endpoints are node-private Unix sockets. No TLS or
	// proxy discovery. Access to either socket requires full node trust.
	cc, err := grpc.NewClient("unix://"+r.socket,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithDisableServiceConfig())
	if err != nil {
		return errors.New("cannot create local CRI client")
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := v1.NewRuntimeServiceClient(cc)
	if r.node != "" {
		inventory, err := r.inventory(ctx, c, bootID)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(inventory)
	}
	if r.network {
		address, err := r.waitingNetwork(ctx, c, localScope)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(address)
	}
	if r.state != "" {
		scope, err := r.retirement(ctx, c, localScope)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(scope)
	}
	got, err := r.inspect(ctx, c)
	if err != nil {
		return err
	}
	if r.sourceUID != "" {
		return compareExecution(out, source, got, time.Now(), r.local)
	}
	return json.NewEncoder(out).Encode(got)
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
