package main

import (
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
