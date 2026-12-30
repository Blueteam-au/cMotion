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
	usage            = "usage: cmotion-cri inspect --pod-uid UID --container-id ID [--socket /run/containerd/containerd.sock|/run/k3s/containerd/containerd.sock] [--wait-start] [--audit-oci]\n       cmotion-cri retirement --state active|retired --pod-uid UID --container-id ID --sandbox-id ID [--socket PATH]"
)

type request struct {
	socket, uid, id, sandbox, state string
	wait, auditOCI                  bool
}

func parse(args []string) (request, error) {
	var r request
	f := flag.NewFlagSet("inspect", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.StringVar(&r.uid, "pod-uid", "", "Kubernetes Pod UID")
	f.StringVar(&r.id, "container-id", "", "complete containerd ID")
	f.StringVar(&r.socket, "socket", containerdSocket, "local socket")
	if len(args) == 0 {
		return request{}, errors.New(usage)
	}
	switch args[0] {
	case "inspect":
		f.BoolVar(&r.auditOCI, "audit-oci", false, "compare the stored containerd OCI specification twice and include private layout evidence")
		f.BoolVar(&r.wait, "wait-start", false, "briefly await the exact created container")
	case "retirement":
		f.StringVar(&r.sandbox, "sandbox-id", "", "complete Pod sandbox ID")
		f.StringVar(&r.state, "state", "", "active or retired")
	default:
		return request{}, errors.New(usage)
	}
	if f.Parse(args[1:]) != nil || f.NArg() != 0 {
		return request{}, errors.New(usage)
	}
	r.id = strings.TrimPrefix(r.id, "containerd://")
	if !cristatus.Target(r.uid, r.id) || r.socket != containerdSocket && r.socket != k3sSocket {
		return request{}, errors.New(usage)
	}
	if args[0] == "retirement" && (!cristatus.Target(r.uid, r.sandbox) || r.id == r.sandbox || r.state != "active" && r.state != "retired") {
		return request{}, errors.New(usage)
	}
	return r, nil
}

func run(args []string, out io.Writer) error {
	r, err := parse(args)
	if err != nil {
		return err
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
	return json.NewEncoder(out).Encode(got)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
