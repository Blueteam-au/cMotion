// Command cmotion-operator serves one Kubernetes namespace on the existing
// cMotion controller host. No network listener or in-cluster worker is needed.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
)

type options struct {
	client   kube.Kubectl
	local    kube.Local
	allowed  []string
	interval time.Duration
	once     bool
}

func parse(args []string) (options, error) {
	var o options
	f := flag.NewFlagSet("cmotion-operator", flag.ContinueOnError)
	f.StringVar(&o.client.Kubeconfig, "kubeconfig", "", "absolute path to trusted operator kubeconfig (required)")
	f.StringVar(&o.client.Context, "context", "", "kubeconfig context")
	f.StringVar(&o.client.Namespace, "namespace", "cmotion-system", "one namespace managed by this controller")
	f.StringVar(&o.local.Config, "config", "/etc/c4-migrate/config.json", "absolute path to cMotion config")
	f.StringVar(&o.local.Binary, "cmotion", "/usr/local/bin/cmotion", "absolute path to the installed cMotion executable")
	names := f.String("workloads", "", "comma-separated allowlist of managed workload names (required)")
	f.DurationVar(&o.interval, "interval", 5*time.Second, "time between reconciliation passes")
	f.BoolVar(&o.once, "once", false, "refresh status and process at most one new request, then exit")
	if err := f.Parse(args); err != nil {
		return o, err
	}
	if f.NArg() != 0 || !filepath.IsAbs(o.client.Kubeconfig) || !filepath.IsAbs(o.local.Config) ||
		!filepath.IsAbs(o.local.Binary) || o.interval < time.Second || o.client.Namespace == "" {
		return o, errors.New("require absolute --kubeconfig, --config and --cmotion, one namespace and --interval >= 1s")
	}
	o.allowed = strings.Split(*names, ",")
	for _, name := range o.allowed {
		if !kube.ValidName(name) {
			return o, fmt.Errorf("specify --workloads with explicit cMotion names: invalid name %q", name)
		}
	}
	return o, nil
}

func run(ctx context.Context, o options) error {
	// Serialize local reconcilers without holding the migration lock while
	// waiting for the API. A controller CLI operation uses its own lock.
	file, err := os.Open(o.local.Config)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("lock operator configuration: %w", err)
	}
	op := kube.Operator{API: o.client, Controller: o.local, Allowed: o.allowed}
	for ctx.Err() == nil {
		err := op.Sync(ctx)
		if o.once {
			return err
		}
		if err != nil {
			log.Printf("reconcile: %v", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(o.interval):
		}
	}
	return nil
}

func main() {
	o, err := parse(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx, o); err != nil {
		log.Fatal(err)
	}
}
