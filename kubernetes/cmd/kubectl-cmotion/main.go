// Command kubectl-cmotion creates immutable check and move requests.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

type options struct {
	client  kube.Kubectl
	cmd     kube.Command
	timeout time.Duration
	journal string
	volumes bool
}

func parse(args []string) (options, error) {
	var o options
	f := flag.NewFlagSet("kubectl cmotion", flag.ContinueOnError)
	f.Usage = func() {
		fmt.Fprintln(f.Output(), `kubectl cmotion check WORKLOAD [--to NODE] [options]
kubectl cmotion move WORKLOAD [--to NODE] [options]
kubectl cmotion evacuate SOURCE [--to NODE] [options]

Experimental seed/check/move/recover pod/NAME -n cmotion-lab --journal DIR [--to NODE]. Evacuation runs all checks first.
Use kubectl get motionworkloads,migrations -n cmotion-system for status.`)
		f.PrintDefaults()
	}
	f.StringVar(&o.journal, "journal", "", "private controller directory for native Pod experiments")
	f.BoolVar(&o.volumes, "include-volumes", false, "include the two dedicated local lab PVCs")
	f.StringVar(&o.client.Kubeconfig, "kubeconfig", "", "kubeconfig path (defaults to kubectl configuration)")
	f.StringVar(&o.client.Context, "context", "", "kubeconfig context")
	f.StringVar(&o.client.Namespace, "namespace", "cmotion-system", "operator namespace")
	f.StringVar(&o.client.Namespace, "n", "cmotion-system", "operator namespace (short form)")
	f.StringVar(&o.cmd.To, "to", "", "destination host (defaults to other host of a pair)")
	f.StringVar(&o.cmd.Profile, "profile", "", "ultra-low-latency, balanced, availability or maintenance")
	f.Int64Var(&o.cmd.MaxPauseMS, "max-pause-ms", 0, "tighten the estimated pause ceiling for checks and moves")
	f.BoolVar(&o.cmd.DryRun, "dry-run", false, "print proposed requests without submitting them")
	f.BoolVar(&o.cmd.Wait, "wait", true, "wait for a result (required for evacuation)")
	f.DurationVar(&o.timeout, "timeout", 35*time.Minute, "overall wait limit, does not cancel accepted moves")
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		f.Usage()
		return o, flag.ErrHelp
	}
	if len(args) < 2 || (args[0] != "move" && args[0] != "check" && args[0] != "evacuate" && args[0] != "seed" && args[0] != "recover") {
		return o, errors.New("expected check WORKLOAD, move WORKLOAD or evacuate SOURCE (see --help)")
	}
	o.cmd.Action, o.cmd.Name = args[0], args[1]
	if err := f.Parse(args[2:]); err != nil {
		return o, err
	}
	// Empty shell substitutions must not select an unintended cluster or
	// destination, or silently drop an explicit pause budget.
	var invalid string
	f.Visit(func(opt *flag.Flag) {
		if opt.Value.String() == "" || opt.Name == "max-pause-ms" && (o.cmd.MaxPauseMS < 1 || o.cmd.MaxPauseMS > 999) {
			invalid = opt.Name
		}
	})
	if invalid != "" {
		return o, fmt.Errorf("invalid value for --%s", invalid)
	}
	pod := strings.HasPrefix(o.cmd.Name, "pod/")
	if o.volumes && !pod {
		return o, errors.New("PVC migration is unsupported, refusing to move any volume")
	}
	if !pod && (o.journal != "" || o.cmd.Action == "seed" || o.cmd.Action == "recover") {
		return o, errors.New("expected pod/NAME for native experiments")
	}
	if f.NArg() != 0 || o.timeout <= 0 || o.client.Namespace == "" || !kube.ValidName(strings.TrimPrefix(o.cmd.Name, "pod/")) {
		return o, errors.New("expected one name, a namespace and a positive timeout (see --help)")
	}
	return o, nil
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "internal-native-guard" {
		if err := native.Guard(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	o, err := parse(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err == nil {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
		defer stop()
		ctx, cancel := context.WithTimeout(ctx, o.timeout)
		defer cancel()
		if strings.HasPrefix(o.cmd.Name, "pod/") {
			err = native.Run(ctx, o.client, o.cmd, o.journal, o.volumes, os.Stdout)
		} else {
			err = o.cmd.Run(ctx, o.client, os.Stdout)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
