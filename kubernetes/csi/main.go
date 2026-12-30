// Command cmotion-csi compares two local read-only CSI observations. It
// never mounts, stages, publishes or enumerates a provider's volume list.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
)

const usage = "usage: cmotion-csi node --driver DRIVER --node NODE [--socket PATH] [--volume-stats --node-uid UID] | cmotion-csi controller --driver DRIVER [--socket PATH] [--volume-ids]"

type request struct {
	uid                  string
	publications         []publication
	driver, node, socket string
	handles              []string
}

func parse(args []string, in io.Reader) (request, error) {
	var r request
	bad := errors.New(usage)
	if len(args) == 0 || args[0] != "node" && args[0] != "controller" {
		return r, bad
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.StringVar(&r.driver, "driver", "", "expected CSI driver name")
	f.StringVar(&r.socket, "socket", "", "approved local CSI socket")
	var query, stats bool
	if args[0] == "node" {
		f.StringVar(&r.node, "node", "", "Kubernetes worker name")
		f.StringVar(&r.uid, "node-uid", "", "worker UID for local CSI publication checks")
		f.BoolVar(&stats, "volume-stats", false, "read compact Pod UID and PV name pairs on stdin")
	} else {
		f.BoolVar(&query, "volume-ids", false, "read volume handles from stdin, one per line")
	}
	if f.Parse(args[1:]) != nil || f.NArg() != 0 || !csistatus.Name(r.driver) ||
		args[0] == "node" && !csistatus.Name(r.node) {
		return request{}, bad
	}
	host := "/var/lib/kubelet/plugins/" + r.driver + "/csi.sock"
	const mounted = "/csi/csi.sock"
	if r.socket == "" {
		r.socket = host
		if r.node == "" {
			r.socket = mounted
		}
	}
	// Registration directories need not equal the plugin name. For
	// example, the upstream NFS manifest uses csi-nfsplugin.
	dir := filepath.Base(filepath.Dir(r.socket))
	if r.socket != mounted && (!csistatus.Name(dir) || r.socket != "/var/lib/kubelet/plugins/"+dir+"/csi.sock") {
		return request{}, bad
	}
	if stats != (r.uid != "") {
		return request{}, bad
	}
	if stats {
		var err error
		r.publications, err = targets(in, r.uid)
		if err != nil {
			return request{}, bad
		}
	}
	if query {
		const max = 128 << 10
		raw, err := io.ReadAll(io.LimitReader(in, max+1))
		if err != nil || len(raw) > max || !utf8.Valid(raw) || bytes.ContainsAny(raw, "\r\x00") {
			return request{}, bad
		}
		seen := map[string]bool{}
		for _, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
			if line == "" || len(line) > 1024 || seen[line] || len(r.handles) >= csistatus.MaxVolumes {
				return request{}, bad
			}
			seen[line] = true
			r.handles = append(r.handles, line)
		}
	}
	return r, nil
}

// Use trusted node-owned paths or an already mounted local socket. Reject
// symlinks, proxies and TCP endpoints. The socket itself requires full trust.
func socket(path string) (os.FileInfo, error) {
	real, err := filepath.EvalSymlinks(path)
	if err == nil && real == path {
		if st, err := os.Lstat(real); err == nil && st.Mode()&os.ModeSocket != 0 {
			return st, nil
		}
	}
	return nil, errors.New("expected a local CSI Unix socket on a trusted path")
}

func (r request) observe(ctx context.Context, cc grpc.ClientConnInterface) (csistatus.Receipt, error) {
	start := time.Now()
	a, err := r.sample(ctx, cc)
	if err != nil {
		return csistatus.Receipt{}, err
	}
	b, err := r.sample(ctx, cc)
	if err != nil {
		return csistatus.Receipt{}, err
	}
	if !reflect.DeepEqual(a, b) || ctx.Err() != nil {
		return csistatus.Receipt{}, errors.New("CSI observation changed or timed out")
	}
	return csistatus.New(a, start)
}

func run(args []string, in io.Reader, out io.Writer) error {
	r, err := parse(args, in)
	if err != nil {
		return err
	}
	before, err := socket(r.socket)
	if err != nil {
		return err
	}
	cc, err := grpc.NewClient("unix://"+r.socket,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithDisableServiceConfig(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(1<<20)))
	if err != nil {
		return errors.New("cannot create local CSI client")
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := r.observe(ctx, cc)
	if err != nil {
		return err
	}
	after, err := socket(r.socket)
	if err != nil || !os.SameFile(before, after) {
		return errors.New("CSI socket changed during observation")
	}
	return json.NewEncoder(out).Encode(result)
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
