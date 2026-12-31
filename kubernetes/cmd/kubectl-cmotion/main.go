// Command kubectl-cmotion creates immutable check and move requests.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

type options struct {
	retainLocal       bool
	nativeLab         bool
	runtimeInventory  string
	workerEvidence    string
	csiEvidence       string
	mountEvidence     string
	ebsEvidence       string
	evidence          string
	client            kube.Kubectl
	cmd               kube.Command
	timeout           time.Duration
	journal           string
	volumes           bool
	inspect           *plan.Options
	selectedNamespace bool
}

func parse(args []string) (options, error) {
	var o options
	var reservation, standby string
	var all, snapshots, auditSnapshots, audit, routes, placement, auditOCI, auditAdmission, auditEvictions bool
	f := flag.NewFlagSet("kubectl cmotion", flag.ContinueOnError)
	f.Usage = func() {
		fmt.Fprintln(f.Output(), `kubectl cmotion check WORKLOAD [--to NODE] [options]
kubectl cmotion move WORKLOAD [--to NODE] [options]
kubectl cmotion evacuate SOURCE [--to NODE] [options]
kubectl cmotion check pod/NAME|deployment/NAME|statefulset/NAME [-n NS] --to NODE [--include-volumes]
kubectl cmotion move pod/NAME|deployment/NAME|statefulset/NAME [-n NS] --to NODE --dry-run
kubectl cmotion plan pod/NAME|deployment/NAME|statefulset/NAME -n NS --to NODE
kubectl cmotion plan node/NAME (-n NS | --all-namespaces) --to NODE
kubectl cmotion evacuate node/NAME --dry-run --all-namespaces --to NODE [--audit-volumes]

On a disposable lab with the separate NativeMigration controller only
kubectl cmotion move pod/NAME|deployment/NAME|statefulset/NAME -n motion-runtime --to NODE --native-lab
kubectl cmotion evacuate node/NAME --all-namespaces --to NODE --native-lab
Use kubectl get nativemigrations -n motion-runtime for lab status.

Native inspection reports persist no changes. --audit-admission and --audit-evictions add
server-side dry runs and require create on the corresponding resource.
A check with blockers exits nonzero.
A successful check cannot authorize a move. Checks and move previews use the selected
kubectl namespace when -n is omitted. Use plan for a report even when blocked.
Experimental seed/check/move/recover pod/NAME -n cmotion-lab --journal DIR [--to NODE]. Evacuation runs all checks first.
Use kubectl get motionworkloads,migrations -n cmotion-system for status.`)
		f.PrintDefaults()
	}
	f.BoolVar(&o.nativeLab, "native-lab", false, "submit an opt-in NativeMigration on the disposable runtime cluster only")
	f.StringVar(&o.journal, "journal", "", "private controller directory for native Pod experiments")
	f.StringVar(&o.runtimeInventory, "node-runtime-evidence", "", "compare a private cmotion-cri inventory for an all-namespace source node with the API, from a regular file or -")
	f.StringVar(&o.workerEvidence, "worker-evidence", "", "compare trusted Linux CPU, kernel and runtime binary observations from a regular file or - for stdin")
	f.StringVar(&o.csiEvidence, "csi-evidence", "", "compare trusted CSI plugin observations on both workers from a regular file or - for stdin")
	f.StringVar(&o.mountEvidence, "mount-evidence", "", "compare fresh cmotion-mounts output for all selected workers from a regular file or - and audit volume aliases")
	f.StringVar(&o.ebsEvidence, "ebs-evidence", "", "compare EC2 DescribeVolumes JSON from a regular file or - and audit volume aliases")
	f.StringVar(&o.evidence, "cri-evidence", "", "compare trusted cmotion-cri JSON receipts from a regular file or - for stdin")
	f.BoolVar(&o.retainLocal, "retain-local-claim", false, "keep the sole experimental local PVC in an admission check or explicit --native-lab volume request")
	f.StringVar(&standby, "standby-claim", "", "audit a retained local PVC pair for a gated standalone Pod (requires volume auditing)")
	f.StringVar(&reservation, "compare-reservation", "", "compare an existing unscheduled copy Pod with the original by name (read-only)")
	f.BoolVar(&auditEvictions, "audit-evictions", false, "test each selected running Pod through the Eviction API with dryRun=All (requires create pods/eviction)")
	f.BoolVar(&auditAdmission, "audit-admission", false, "compare a gated standalone Pod via server-side dry run (requires create pods)")
	f.BoolVar(&auditOCI, "audit-oci", false, "require fresh cmotion-cri --audit-oci observations for the entire selected workload")
	f.BoolVar(&all, "all-namespaces", false, "include all namespaces in a node plan")
	f.BoolVar(&auditSnapshots, "audit-snapshots", false, "compare dynamic CSI snapshots, restores and clones with the selected PVCs and audit PV aliases")
	f.BoolVar(&snapshots, "snapshot-classes", false, "also list matching CSI snapshot classes in a plan")
	f.BoolVar(&placement, "audit-placement", false, "read all Pods, Nodes and Namespaces to check Pod affinity, anti-affinity and topology spread")
	f.BoolVar(&routes, "audit-routes", false, "reconcile selector Services with observed Pod endpoints and detect additional EndpointSlice references")
	f.BoolVar(&audit, "audit-volumes", false, "look for duplicate CSI handles and audit source attachments on whole-node plans")
	f.BoolVar(&o.volumes, "include-volumes", false, "audit CSI volume aliases in a native check or preview, or include the supervised lab PVCs")
	f.StringVar(&o.client.Kubeconfig, "kubeconfig", "", "kubeconfig path (defaults to kubectl configuration)")
	f.StringVar(&o.client.Context, "context", "", "kubeconfig context")
	f.StringVar(&o.client.Namespace, "namespace", "cmotion-system", "operator namespace or explicit scope of a plan")
	f.StringVar(&o.client.Namespace, "n", "cmotion-system", "namespace (short form)")
	f.StringVar(&o.cmd.To, "to", "", "destination host (defaults to other host of a pair)")
	f.StringVar(&o.cmd.Profile, "profile", "", "ultra-low-latency, balanced, availability or maintenance")
	f.Int64Var(&o.cmd.MaxPauseMS, "max-pause-ms", 0, "tighten the estimated pause ceiling for checks and moves")
	f.BoolVar(&o.cmd.DryRun, "dry-run", false, "print proposed requests without submitting them")
	f.BoolVar(&o.cmd.Wait, "wait", true, "wait for a result (required for host evacuation)")
	f.DurationVar(&o.timeout, "timeout", 35*time.Minute, "overall wait limit, does not cancel accepted moves")
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		f.Usage()
		return o, flag.ErrHelp
	}
	if len(args) < 2 || (args[0] != "plan" && args[0] != "move" && args[0] != "check" && args[0] != "evacuate" && args[0] != "seed" && args[0] != "recover") {
		return o, errors.New("expected check WORKLOAD, move WORKLOAD or evacuate SOURCE (see --help)")
	}
	o.cmd.Action, o.cmd.Name = args[0], args[1]
	if err := f.Parse(args[2:]); err != nil {
		return o, err
	}
	// Empty shell substitutions must not select an unintended cluster or
	// destination, or silently drop an explicit pause budget.
	var invalid string
	explicitNS := false
	f.Visit(func(opt *flag.Flag) {
		if o.nativeLab {
			switch opt.Name {
			case "native-lab", "to", "n", "namespace", "context", "kubeconfig", "all-namespaces", "include-volumes", "retain-local-claim", "wait", "timeout", "dry-run":
			default:
				invalid = opt.Name
			}
		}
		if opt.Name == "namespace" || opt.Name == "n" {
			explicitNS = true
		}
		if opt.Value.String() == "" || opt.Name == "max-pause-ms" && (o.cmd.MaxPauseMS < 1 || o.cmd.MaxPauseMS > 999) {
			invalid = opt.Name
		}
	})
	if invalid != "" {
		return o, fmt.Errorf("invalid value for --%s", invalid)
	}
	stdin := 0
	for _, source := range []string{o.evidence, o.ebsEvidence, o.csiEvidence, o.mountEvidence, o.workerEvidence, o.runtimeInventory} {
		if source == "-" {
			stdin++
		}
	}
	if auditOCI && o.evidence == "" {
		return o, errors.New("--audit-oci requires --cri-evidence")
	}
	if stdin > 1 {
		return o, errors.New("only one evidence source may read stdin")
	}
	kind, _, resource := strings.Cut(o.cmd.Name, "/")
	if o.runtimeInventory != "" && (!resource || kind != "node" || !all || o.cmd.Action != "plan" && o.cmd.Action != "evacuate") {
		return o, errors.New("--node-runtime-evidence requires node/NAME and --all-namespaces")
	}
	workload := resource && (kind == "pod" || kind == "deployment" || kind == "statefulset")
	if o.nativeLab {
		opts := plan.Options{Resource: o.cmd.Name, To: o.cmd.To, AllNamespaces: all}
		if explicitNS {
			opts.Namespace = o.client.Namespace
		}
		individual := o.cmd.Action == "move" && workload && opts.Namespace == nativejob.Namespace && !all
		node := o.cmd.Action == "evacuate" && kind == "node" && all && !explicitNS && nativejob.Worker(strings.TrimPrefix(o.cmd.Name, "node/"))
		if o.retainLocal && (!o.volumes || !node && kind != "pod") {
			return o, errors.New("--retain-local-claim needs --include-volumes and a lab Pod or whole worker")
		}
		if f.NArg() != 0 || o.timeout <= 0 || !nativejob.Worker(o.cmd.To) || !(individual || node) || opts.Validate() != nil {
			return o, errors.New("--native-lab requires an explicit move in motion-runtime or all-namespace node evacuation between lab workers")
		}
		o.client.Namespace = nativejob.Namespace
		return o, nil
	}
	preview := o.journal == "" && workload && (o.cmd.Action == "check" || o.cmd.Action == "move" && o.cmd.DryRun)
	if workload && o.journal == "" && o.cmd.Action == "move" && !o.cmd.DryRun {
		return o, errors.New("existing Kubernetes workloads are inspection only, use check or move --dry-run. Supervised Pod moves require --journal")
	}
	if preview || o.cmd.Action == "plan" || o.cmd.Action == "evacuate" && strings.HasPrefix(o.cmd.Name, "node/") {
		if o.cmd.Action == "evacuate" && !o.cmd.DryRun {
			return o, errors.New("native node evacuation is inspection only, specify --dry-run")
		}
		if f.NArg() != 0 || o.timeout <= 0 || (o.volumes && !preview) || o.journal != "" || !o.cmd.Wait || o.cmd.Profile != "" || o.cmd.MaxPauseMS != 0 {
			return o, errors.New("unexpected plan argument or execution option")
		}
		o.inspect = &plan.Options{
			Resource: o.cmd.Name, To: o.cmd.To, AllNamespaces: all,
			Snapshots: snapshots || auditSnapshots, AuditSnapshots: auditSnapshots,
			AuditRoutes: routes, AuditPlacement: placement, AuditOCI: auditOCI, AuditAdmission: auditAdmission, Reservation: reservation, StandbyClaim: standby, RetainLocalClaim: o.retainLocal, AuditEvictions: auditEvictions,
			AuditVolumes: audit || auditSnapshots || o.volumes || o.ebsEvidence != "" || o.csiEvidence != "" || o.mountEvidence != "",
		}
		if explicitNS {
			o.inspect.Namespace = o.client.Namespace
		} else if preview {
			// Validate the resource, target and options before opening the
			// kubeconfig. Resolve and pin the actual namespace only at run time.
			o.selectedNamespace = true
			check := *o.inspect
			check.Namespace = "default"
			return o, check.Validate()
		}
		return o, o.inspect.Validate()
	}
	if all || auditEvictions || auditAdmission || o.retainLocal || standby != "" || reservation != "" || snapshots || auditSnapshots || audit || routes || placement || o.workerEvidence != "" || o.evidence != "" || o.ebsEvidence != "" || o.csiEvidence != "" || o.mountEvidence != "" {
		return o, errors.New("use inventory options with a native plan, check or dry run")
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
		if o.nativeLab {
			// Pin the selected context before inspection and submission.
			var client kube.Kubectl
			client, err = o.client.SelectedNamespace(ctx)
			if err == nil {
				client.Namespace = nativejob.Namespace
				err = nativejob.Run(ctx, client, o.cmd, nativejob.VolumeOptions{Include: o.volumes, RetainLocalClaim: o.retainLocal}, os.Stdout, os.Stderr)
			}
		} else if o.inspect != nil {
			err = o.inspectWorkload(ctx, os.Stdout)
		} else if strings.HasPrefix(o.cmd.Name, "pod/") {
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

func readEvidence[T any](path string, read func(io.Reader) (T, error)) (T, error) {
	if path == "-" {
		return read(os.Stdin)
	}
	var zero T
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() {
		return zero, errors.New("evidence requires a readable regular file or - for stdin")
	}
	file, err := os.Open(path)
	if err != nil {
		return zero, errors.New("could not open evidence file")
	}
	defer file.Close()
	now, err := file.Stat()
	if err != nil || !os.SameFile(before, now) {
		return zero, errors.New("evidence file changed during open")
	}
	return read(file)
}

func (o options) inspectWorkload(ctx context.Context, out io.Writer) error {
	opts := *o.inspect
	if o.runtimeInventory != "" {
		r, err := readEvidence(o.runtimeInventory, cristatus.ReadInventory)
		if err != nil {
			return err
		}
		opts.NodeRuntime = r
	}
	if o.workerEvidence != "" {
		rows, err := readEvidence(o.workerEvidence, workerstatus.Read)
		if err != nil {
			return err
		}
		opts.Workers = rows
	}
	if o.csiEvidence != "" {
		rows, err := readEvidence(o.csiEvidence, csistatus.Read)
		if err != nil {
			return err
		}
		opts.CSI = rows
	}
	if o.mountEvidence != "" {
		rows, err := readEvidence(o.mountEvidence, mountstate.Read)
		if err != nil {
			return err
		}
		opts.Mounts = rows
	}
	if o.evidence != "" {
		rows, err := readEvidence(o.evidence, cristatus.Read)
		if err != nil {
			return err
		}
		opts.CRI = rows
	}
	if o.ebsEvidence != "" {
		data, err := readEvidence(o.ebsEvidence, plan.ReadEBSEvidence)
		if err != nil {
			return err
		}
		opts.EBS = data
	}
	if o.selectedNamespace {
		client, err := o.client.SelectedNamespace(ctx)
		if err != nil {
			return err
		}
		o.client = client
		opts.Namespace = client.Namespace
	}
	result, err := plan.Inspect(ctx, o.client, opts)
	if err != nil {
		return err
	}
	if err = json.NewEncoder(out).Encode(result); err != nil {
		return err
	}
	if o.cmd.Action == "check" && len(result.Blockers) > 0 {
		return errors.New("native preflight found blockers, see the JSON report")
	}
	return nil
}
