package kube

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestPreviewPodUsesServerDryRunAndPrivateStdin(t *testing.T) {
	dir := t.TempDir()
	script := `#!/bin/sh
set -eu
test "$*" = "--request-timeout=10s --namespace=warehouse --kubeconfig=cfg --context=work create --dry-run=server --validate=strict -f - -o=json"
IFS= read -r raw || test -n "$raw"
test "$raw" = '{"kind":"Pod","example":"confidential"}'
if test -n "$REJECT"; then
  echo "$raw" >&2
  exit 1
fi
printf '%s' '{"kind":"Pod"}'
`
	if err := os.WriteFile(filepath.Join(dir, "kubectl"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	k := Kubectl{Namespace: "warehouse", Kubeconfig: "cfg", Context: "work"}
	input := json.RawMessage(`{"kind":"Pod","example":"confidential"}`)
	t.Setenv("REJECT", "")
	raw, err := k.PreviewPod(context.Background(), input)
	if err != nil || string(raw) != `{"kind":"Pod"}` {
		t.Fatal(err)
	}
	t.Setenv("REJECT", "yes")
	if raw, err = k.PreviewPod(context.Background(), input); err == nil || err.Error() != "server dry run failed" || raw != nil {
		t.Fatal("unexpected dry run diagnostic")
	}
}

func TestStatusUsesIdentityAndVersionPreconditions(t *testing.T) {
	m := Metadata{Name: "test", UID: "one", Version: "2"}
	data, err := statusPatch(m, Status{Phase: "Running"})
	if err != nil {
		t.Fatal(err)
	}
	var patch []struct {
		Op, Path string
		Value    any
	}
	if err := json.Unmarshal(data, &patch); err != nil {
		t.Fatal(err)
	}
	if len(patch) != 3 || patch[0].Op != "test" || patch[0].Path != "/metadata/uid" || patch[0].Value != "one" ||
		patch[1].Op != "test" || patch[1].Path != "/metadata/resourceVersion" || patch[1].Value != "2" ||
		patch[2].Op != "add" || patch[2].Path != "/status" || patch[2].Value.(map[string]any)["phase"] != "Running" {
		t.Fatalf("unconditional patch: %s", data)
	}
	if _, err := statusPatch(Metadata{Name: "test"}, Status{}); err == nil {
		t.Fatal("patch without object identity")
	}
}

func TestHostRequiresMatchingCheckResult(t *testing.T) {
	dir := t.TempDir()
	const script = `#!/bin/sh
set -eu
test "$1" = --config && test "$2" = /some/config || exit 20
shift 2
case "$1" in
  status) printf '%s' '{"version":1,"owners":{"demo":{"node":"a","generation":"fedcba9876543210fedcba9876543210","fingerprint":"local"}}}' ;;
  receipt) printf '%s' null ;;
  --if-owner)
    test "$2" = "a/fedcba9876543210fedcba9876543210" && test "$3" = check && test "$4" = demo && test "$5" = b && test "$#" = 5 || exit 21
    printf '%s' "$CHECK_RESULT" ;;
  *) exit 22 ;;
esac
`
	path := filepath.Join(dir, "controller")
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	host := Local{Binary: path, Config: "/some/config"}
	s, err := host.State()
	if err != nil || s.Owners["demo"].Generation != generation {
		t.Fatalf("status: %v %v", s, err)
	}
	if job, err := host.Receipt(generation); job != nil || err != nil {
		t.Fatalf("receipt: %v %v", job, err)
	}
	_, api, _ := fixture()
	m := api.request
	m.Spec.Action = "Check"
	for _, result := range []string{
		`{"ready":true,"source":"a","target":"b","workload":"demo"}`,
		`{"ready":false,"source":"a","target":"b","workload":"demo"}`,
		`{"ready":true,"source":"a","target":"b","workload":"test"}`,
		`{"ready":true,"source":"b","target":"a","workload":"demo"}`,
		`{"ready":true}`,
		"",
	} {
		t.Setenv("CHECK_RESULT", result)
		err := host.Execute(m, "")
		if (err == nil) != (result == `{"ready":true,"source":"a","target":"b","workload":"demo"}`) {
			t.Fatalf("check %s: %v", result, err)
		}
	}
}

func TestCanceledAPIRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (Kubectl{Namespace: "test", Kubeconfig: "/nonexistent"}).Workloads(ctx); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestOnlyRecognizedHostRefusalsReachStatus(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nprintf '%s' \"$FAILURE\"\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"Check", "Move"} {
		for _, reason := range []string{"PauseBudgetUnavailable", "private diagnostic", "Committed"} {
			t.Setenv("FAILURE", `{"reason":"`+reason+`"}`)
			op, api, h := fixture()
			api.request.Spec.Action = action
			h.run = (Local{Binary: path, Config: "/some/config"}).Execute
			if err := op.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := action + "Failed"
			if reason == "PauseBudgetUnavailable" {
				want = reason
			}
			if api.request.Status.Phase != "Failed" || api.request.Status.Reason != want {
				t.Fatalf("%s refusal %q: %+v", action, reason, api.request.Status)
			}
		}
	}
}
