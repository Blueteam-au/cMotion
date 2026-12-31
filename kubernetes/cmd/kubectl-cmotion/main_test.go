package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCommandLine(t *testing.T) {
	opt, err := parse(strings.Fields("move registry --to b -n sales --profile balanced --max-pause-ms 750 --dry-run"))
	if err != nil || opt.client.Namespace != "sales" || opt.cmd.To != "b" || opt.cmd.Name != "registry" ||
		!opt.cmd.DryRun || !opt.cmd.Wait || opt.cmd.MaxPauseMS != 750 || opt.cmd.Profile != "balanced" {
		t.Fatalf("%+v %v", opt, err)
	}
	for _, args := range []string{
		"", "move", "move registry --to b extra", "move registry --timeout 0", "forget demo", "check demo --namespace=",
		"move demo --to=", "move demo --max-pause-ms=0", "move demo --kubeconfig=", "move demo --context=", "evacuate a --profile=",
	} {
		if _, err := parse(strings.Fields(args)); err == nil {
			t.Fatalf("accepted %q", args)
		}
	}
}

func TestLabSyntax(t *testing.T) {
	for _, action := range []string{"seed", "check", "move", "recover"} {
		o, err := parse(strings.Fields(action + " pod/ledger -n cmotion-lab --journal /tmp/example --include-volumes"))
		if err != nil || !o.volumes || o.cmd.Name != "pod/ledger" || o.journal != "/tmp/example" {
			t.Fatal(action, err)
		}
	}
	for _, bad := range []string{"move demo --include-volumes", "move demo --journal path", "recover demo", "seed demo", "move pod/", "check pod/../../other", "check deployment/test"} {
		if _, err := parse(strings.Fields(bad)); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestInspectionIsSeparateFromExecution(t *testing.T) {
	for _, args := range []string{
		"plan pod/cache-0 -n dev --to node-2.local",
		"plan statefulset/cache -n dev --to b --snapshot-classes --audit-volumes",
		"plan deployment/cache --namespace=dev --to b",
		"evacuate node/worker-a.local --all-namespaces --dry-run --to b",
	} {
		o, err := parse(strings.Fields(args))
		if err != nil || o.inspect == nil {
			t.Errorf("%s: %v", args, err)
		}
	}
	for _, args := range []string{
		"plan pod/x --to worker-b", "plan pod/x -n ns", "plan pod/--all -n ns --to b",
		"plan node/a -n ns --all-namespaces --to b", "plan pod/a --all-namespaces --to b",
		"plan node/a --all-namespaces --to a", "plan node/a --to b --all-namespaces extra",
		"plan node/a --to b --all-namespaces --journal path", "plan pod/a -n ns --to b --include-volumes",
		"plan node/../../ --to b -n ns", "plan pod/a -n ns --to --all", "evacuate node/a -n ns --to b",
		"evacuate a --all-namespaces", "check foo --snapshot-classes", "move deployment/web --to b",
		"move pod/ledger -n cmotion-lab --journal /tmp/test --audit-volumes",
	} {
		if _, err := parse(strings.Fields(args)); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
}

func TestNativeWorkloadPreview(t *testing.T) {
	for _, target := range []string{"pod/db-0", "statefulset/db", "deployment/web"} {
		for _, op := range []string{"check " + target, "move " + target + " --dry-run"} {
			o, err := parse(strings.Fields(op + " --to worker-02 --include-volumes --snapshot-classes"))
			if err != nil || o.inspect == nil || !o.selectedNamespace || !o.inspect.AuditVolumes || !o.inspect.Snapshots ||
				o.inspect.Namespace != "" || o.inspect.Resource != target || o.inspect.To != "worker-02" {
				t.Fatal(o, err)
			}
			o, err = parse(strings.Fields(op + " --to worker-02 -n ns --context work"))
			if err != nil || o.inspect == nil || o.selectedNamespace || o.inspect.Namespace != "ns" || o.client.Context != "work" || o.inspect.AuditVolumes {
				t.Fatal(o, err)
			}
		}
	}
	for _, bad := range []string{
		"move pod/db -n sales --to b", "move statefulset/db --to b --include-volumes",
		"move pod/db --to b --dry-run --all-namespaces", "check statefulset/db --to b --profile balanced",
		"check deployment/db --to b --max-pause-ms 900", "move pod/db --dry-run --wait=false --to worker",
		"check pod/db --all-namespaces --to b", "check pod/db -n --to b", "check deployment/invalid/../x --to b",
	} {
		if _, err := parse(strings.Fields(bad)); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	for _, legacy := range []string{"check db --to b", "check pod/ledger -n cmotion-lab --journal /tmp/ex --to b",
		"move pod/ledger -n cmotion-lab --journal /tmp/ex --to b --dry-run", "move db --to b --dry-run"} {
		o, err := parse(strings.Fields(legacy))
		if err != nil || o.inspect != nil || o.selectedNamespace {
			t.Fatal(legacy, err)
		}
	}
}

func TestEvidenceScope(t *testing.T) {
	for _, line := range []string{"check pod/db", "move deployment/web --dry-run", "plan statefulset/db", "evacuate node/a --dry-run"} {
		o, err := parse(strings.Fields(line + " -n ns --to b --cri-evidence -"))
		if err != nil || o.inspect == nil || o.evidence != "-" {
			t.Fatal(line, err)
		}
	}
	for _, line := range []string{"check db", "move pod/db", "move pod/ledger --journal ledger", "evacuate a", "recover pod/db --journal j"} {
		if _, err := parse(strings.Fields(line + " -n ns --to b --cri-evidence file")); err == nil {
			t.Fatal("unexpected execution option", line)
		}
	}
}

func TestEBSEvidenceScope(t *testing.T) {
	for _, line := range []string{"check pod/db", "move deployment/web --dry-run", "plan statefulset/db", "evacuate node/a --dry-run"} {
		o, err := parse(strings.Fields(line + " -n ns --to b --ebs-evidence - --cri-evidence observations.json"))
		if err != nil || o.inspect == nil || !o.inspect.AuditVolumes || o.ebsEvidence != "-" || o.evidence != "observations.json" {
			t.Fatal(line, err)
		}
	}
	for _, line := range []string{"check db", "move pod/db", "move pod/ledger --journal ledger", "evacuate a", "recover pod/db --journal j", "check pod/db --cri-evidence -"} {
		if _, err := parse(strings.Fields(line + " -n ns --to b --ebs-evidence -")); err == nil {
			t.Fatal("unexpected evidence option", line)
		}
	}
}

func TestEvidenceFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "trusted")
	if err := os.WriteFile(path, []byte("plain"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, path+".link"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{dir, path + ".link", path + ".missing"} {
		if _, err := readEvidence(bad, io.ReadAll); err == nil {
			t.Fatal("expected a regular file")
		}
	}
	if raw, err := readEvidence(path, io.ReadAll); err != nil || string(raw) != "plain" {
		t.Fatal(err)
	}
}

func TestRouteAndPlacementAuditScope(t *testing.T) {
	for _, line := range []string{"check pod/db", "move deployment/web --dry-run", "plan statefulset/db", "evacuate node/a --dry-run"} {
		o, err := parse(strings.Fields(line + " -n ns --to b --audit-placement --audit-routes"))
		if err != nil || o.inspect == nil || !o.inspect.AuditRoutes || !o.inspect.AuditPlacement {
			t.Fatal(line, err)
		}
	}
	for _, line := range []string{"check db", "move pod/db", "move pod/ledger --journal ledger", "evacuate a"} {
		for _, option := range []string{"--audit-routes", "--audit-placement"} {
			if _, err := parse(strings.Fields(line + " -n ns --to b " + option)); err == nil {
				t.Fatal("unexpected audit option", line, option)
			}
		}
	}
}

func TestMountEvidenceScope(t *testing.T) {
	for _, line := range []string{"check pod/db", "move deployment/web --dry-run", "plan statefulset/db", "evacuate node/a --dry-run"} {
		o, err := parse(strings.Fields(line + " -n ns --to b --mount-evidence - --ebs-evidence ebs.json --cri-evidence cri.json"))
		if err != nil || o.inspect == nil || !o.inspect.AuditVolumes || o.mountEvidence != "-" || o.ebsEvidence != "ebs.json" || o.evidence != "cri.json" {
			t.Fatal(line, err)
		}
	}
	for _, line := range []string{"check db", "move pod/db", "move pod/ledger --journal ledger", "evacuate a", "recover pod/db --journal j", "check pod/db --cri-evidence -", "check pod/db --ebs-evidence -"} {
		if _, err := parse(strings.Fields(line + " -n ns --to b --mount-evidence -")); err == nil {
			t.Fatal("unexpected mount audit", line)
		}
	}
}

func TestSnapshotAuditScope(t *testing.T) {
	for _, cmd := range []string{"plan pod/db -n test", "move statefulset/api --dry-run", "evacuate node/a --dry-run --all-namespaces"} {
		parsed, err := parse(strings.Fields(cmd + " --to b --audit-snapshots"))
		if err != nil || parsed.inspect == nil || !parsed.inspect.AuditSnapshots || !parsed.inspect.AuditVolumes || !parsed.inspect.Snapshots {
			t.Fatal(cmd, parsed, err)
		}
	}
	for _, cmd := range []string{"move pod/db -n test --journal /private", "move docker", "evacuate a", "check docker"} {
		if _, err := parse(strings.Fields(cmd + " --to b --audit-snapshots")); err == nil {
			t.Fatal("unexpected live operation", cmd)
		}
	}
}

func TestOCIAuditNeedsEvidenceAndReadOnlyScope(t *testing.T) {
	for _, cmd := range []string{"check pod/app", "move deployment/app --dry-run", "plan statefulset/app", "evacuate node/a --dry-run"} {
		line := cmd + " -n ns --to b --audit-oci"
		o, err := parse(strings.Fields(line + " --cri-evidence -"))
		if err != nil || o.inspect == nil || !o.inspect.AuditOCI {
			t.Fatal(line, err)
		}
		if _, err := parse(strings.Fields(line)); err == nil {
			t.Fatal("audit ignored without observations")
		}
	}
	for _, cmd := range []string{"check db", "move pod/app", "move pod/app --journal path", "evacuate a", "evacuate node/a"} {
		if _, err := parse(strings.Fields(cmd + " -n ns --to b --audit-oci --cri-evidence file")); err == nil {
			t.Fatal("audit accepted for execution", cmd)
		}
	}
}

func TestEvictionPreviewExplicitInventoryOnly(t *testing.T) {
	for _, cmd := range []string{"check pod/cache", "check deployment/cache", "plan statefulset/db -n db", "move pod/x --dry-run", "evacuate node/a --all-namespaces --dry-run"} {
		o, err := parse(strings.Fields(cmd + " --audit-evictions --to b"))
		if err != nil || o.inspect == nil || !o.inspect.AuditEvictions {
			t.Fatal(cmd, err)
		}
	}
	for _, cmd := range []string{"check db", "move pod/x", "check pod/db --journal j", "evacuate a", "evacuate node/a --all-namespaces"} {
		if _, err := parse(strings.Fields(cmd + " --to b --audit-evictions")); err == nil {
			t.Fatal(cmd)
		}
	}
}

func TestAdmissionAuditCannotExecute(t *testing.T) {
	const reservation = "copy-aaaaaaaaaaaa"
	for _, mode := range []string{"--audit-admission", "--compare-reservation " + reservation} {
		for _, cmd := range []string{"plan pod/db -n ns", "check pod/db", "move pod/db --dry-run"} {
			o, err := parse(strings.Fields(cmd + " --to b " + mode))
			if err != nil || o.inspect == nil || o.inspect.AuditAdmission != (mode == "--audit-admission") ||
				(o.inspect.Reservation == reservation) == o.inspect.AuditAdmission {
				t.Fatal(cmd, mode, err)
			}
		}
		for _, cmd := range []string{"check db", "move pod/db", "move pod/db --journal private",
			"check deployment/db", "plan statefulset/db", "evacuate node/a --dry-run", "recover pod/db --journal j"} {
			if _, err := parse(strings.Fields(cmd + " --to b -n ns " + mode)); err == nil {
				t.Fatal(cmd, mode)
			}
		}
	}
	for _, invalid := range []string{"other", "../unsafe", "--option", reservation + " --audit-admission"} {
		if _, err := parse(strings.Fields("plan pod/db -n ns --to b --compare-reservation " + invalid)); err == nil {
			t.Fatal(invalid)
		}
	}
}

func TestWorkerEvidenceIsInventoryOnly(t *testing.T) {
	for _, line := range []string{"check pod/db", "move deployment/web --dry-run", "plan statefulset/db", "evacuate node/a --dry-run"} {
		o, err := parse(strings.Fields(line + " -n ns --to b --worker-evidence - --cri-evidence runtime"))
		if err != nil || o.inspect == nil || o.inspect.AuditVolumes || o.workerEvidence != "-" {
			t.Fatal(line, err)
		}
	}
	for _, line := range []string{"check db", "move pod/db", "move pod/db --journal j", "evacuate a", "recover pod/db --journal j",
		"check pod/db --cri-evidence -", "check pod/db --ebs-evidence -", "check pod/db --mount-evidence -", "check pod/db --csi-evidence -"} {
		if _, err := parse(strings.Fields(line + " -n ns --to b --worker-evidence -")); err == nil {
			t.Fatal("unexpected worker evidence", line)
		}
	}
}

func TestCSIEvidenceIsInventoryOnly(t *testing.T) {
	for _, line := range []string{"check pod/db", "move deployment/web --dry-run", "plan statefulset/db", "evacuate node/a --dry-run"} {
		o, err := parse(strings.Fields(line + " -n ns --to b --csi-evidence - --mount-evidence mounts --ebs-evidence ebs --cri-evidence runtime"))
		if err != nil || o.inspect == nil || !o.inspect.AuditVolumes || o.csiEvidence != "-" {
			t.Fatal(line, err)
		}
	}
	for _, line := range []string{"check db", "move pod/db", "move pod/db --journal j", "evacuate a", "recover pod/db --journal j",
		"check pod/db --cri-evidence -", "check pod/db --ebs-evidence -", "check pod/db --mount-evidence -"} {
		if _, err := parse(strings.Fields(line + " -n ns --to b --csi-evidence -")); err == nil {
			t.Fatal("unexpected driver evidence", line)
		}
	}
}

func TestNodeRuntimeEvidenceScope(t *testing.T) {
	for _, command := range []string{"plan node/a", "evacuate node/a --dry-run"} {
		o, err := parse(strings.Fields(command + " --all-namespaces --to b --node-runtime-evidence -"))
		if err != nil || o.inspect == nil || o.runtimeInventory != "-" || !o.inspect.AllNamespaces {
			t.Fatal(err)
		}
	}
	for _, command := range []string{
		"plan node/a -n project", "check pod/example -n project", "plan deployment/app -n project",
		"evacuate node/a --all-namespaces", "move pod/test --dry-run -n ns", "evacuate a", "move registered",
		"plan node/a --all-namespaces --cri-evidence -", "plan node/a --all-namespaces --mount-evidence -",
	} {
		if _, err := parse(strings.Fields(command + " --to b --node-runtime-evidence -")); err == nil {
			t.Fatal(command)
		}
	}
}

func TestOptInNativeRequest(t *testing.T) {
	for _, args := range []string{
		"move pod/cache -n motion-runtime --to worker-b --native-lab",
		"move deployment/frontend --namespace=motion-runtime --to worker-a --wait=false --native-lab",
		"move statefulset/db -n motion-runtime --to worker-a --native-lab --include-volumes --dry-run",
		"evacuate node/worker-b --all-namespaces --to worker-a --native-lab --wait=false",
	} {
		o, err := parse(strings.Fields(args))
		if err != nil || !o.nativeLab || o.inspect != nil || o.client.Namespace != "motion-runtime" {
			t.Fatalf("invalid %s %v", args, err)
		}
	}
	for _, args := range []string{
		"move pod/cache", "move pod/cache -n default", "move pod/cache -n motion-runtime --profile balanced",
		"move deployment/app -n motion-runtime --max-pause-ms 50", "move pod/cache -n motion-runtime --audit-admission",
		"move pod/cache -n motion-runtime --journal /tmp/authority", "move demo -n motion-runtime",
		"move pod/ -n motion-runtime", "check pod/test -n motion-runtime", "plan node/worker-b --all-namespaces",
		"evacuate node/worker-a --all-namespaces", "evacuate node/worker-b -n motion-runtime",
		"evacuate node/worker-b --all-namespaces -n motion-runtime", "evacuate worker-b --all-namespaces",
		"move pod/a -n motion-runtime --cri-evidence -", "move pod/a -n motion-runtime --all-namespaces",
	} {
		if _, err := parse(strings.Fields(args + " --native-lab --to worker-a")); err == nil {
			t.Fatalf("accepted %s", args)
		}
	}
}

func TestNativeRetainedClaimOptions(t *testing.T) {
	for _, subject := range []string{"move pod/cache -n motion-runtime", "evacuate node/worker-a --all-namespaces"} {
		base := subject + " --native-lab --to worker-b --retain-local-claim"
		if _, err := parse(strings.Fields(base)); err == nil {
			t.Fatal("implicit claim mutation", subject)
		}
		if o, err := parse(strings.Fields(base + " --include-volumes")); err != nil || !o.retainLocal || !o.nativeLab {
			t.Fatal(subject, err)
		}
	}
	for _, subject := range []string{"move statefulset/store", "move deployment/web"} {
		if _, err := parse(strings.Fields(subject + " -n motion-runtime --native-lab --to worker-b --retain-local-claim --include-volumes")); err == nil {
			t.Fatal("unsupported retained controller volume", subject)
		}
	}
}

func TestExplicitStandbyClaimIsPreviewOnly(t *testing.T) {
	for _, command := range []string{
		"plan pod/cache -n app --audit-volumes --audit-admission",
		"move pod/cache -n app --dry-run --include-volumes --compare-reservation copy-0123456789ab",
		"check pod/cache -n app --include-volumes --audit-admission",
	} {
		kept, err := parse(strings.Fields(command + " --to b --retain-local-claim"))
		if err != nil || kept.inspect == nil || !kept.inspect.RetainLocalClaim || kept.inspect.StandbyClaim != "" {
			t.Fatal(command, err)
		}
		if _, err := parse(strings.Fields(command + " --to b --retain-local-claim --standby-claim standby")); err == nil {
			t.Fatal("two strategies")
		}
		opts, err := parse(strings.Fields(command + " --to b --standby-claim standby"))
		if err != nil || opts.inspect == nil || opts.inspect.StandbyClaim != "standby" || !opts.inspect.AuditVolumes {
			t.Fatal(command, err)
		}
	}
	for _, command := range []string{
		"check pod/cache --audit-admission", "check pod/cache --audit-volumes", "check deployment/cache --include-volumes --audit-admission",
		"move pod/cache --native-lab --include-volumes", "move pod/cache --journal /private",
		"move cache", "evacuate node/a --dry-run --audit-volumes",
	} {
		if opts, err := parse(strings.Fields(command + " --to worker-b -n motion-runtime --retain-local-claim")); (err == nil) != (command == "move pod/cache --native-lab --include-volumes") || err == nil && !opts.retainLocal {
			t.Fatal(command)
		}
		if _, err := parse(strings.Fields(command + " --to worker-b -n motion-runtime --standby-claim standby")); err == nil {
			t.Fatal(command)
		}
	}
}
