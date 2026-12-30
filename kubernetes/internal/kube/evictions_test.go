package kube

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestEvictionRequiresBothDryRunMarkersAndExactStatus(t *testing.T) {
	dir := t.TempDir()
	script := `#!/bin/sh
set -eu
test "$*" = "--request-timeout=10s --namespace=sales --kubeconfig=fixture --context=lab create --raw /api/v1/namespaces/sales/pods/cache.1/eviction?dryRun=All&fieldValidation=Strict -f -"
cat >"$CAPTURE"
printf '%s' "$ANSWER"
exit "$RESULT"
`
	if err := os.WriteFile(filepath.Join(dir, "kubectl"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	capture := filepath.Join(dir, "body")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CAPTURE", capture)
	const success = `{"apiVersion":"v1","kind":"Status","status":"Success"}`
	t.Setenv("ANSWER", success)
	t.Setenv("RESULT", "0")
	k := Kubectl{Namespace: "default", Kubeconfig: "fixture", Context: "lab"}
	for _, input := range [][4]string{{"", "cache.1", "uid", "3"}, {"sales.other", "cache.1", "uid", "3"}, {"sales", "cache.1", "", "3"},
		{"sales", "../cache", "uid", "3"}, {"sales", "cache.1", "uid", ""}, {"sales", "cache?dryRun=", "uid", "3"}} {
		if err := k.PreviewEviction(context.Background(), input[0], input[1], input[2], input[3]); err == nil {
			t.Fatal(input)
		}
	}
	if _, err := os.Stat(capture); !os.IsNotExist(err) {
		t.Fatal("invalid identities reached kubectl")
	}
	preview := func() error { return k.PreviewEviction(context.Background(), "sales", "cache.1", "uid", "3") }
	if err := preview(); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(capture)
	if err != nil {
		t.Fatal(err)
	}
	var actual, expected map[string]any
	want := `{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"cache.1","namespace":"sales"},
		"deleteOptions":{"dryRun":["All"],"preconditions":{"uid":"uid","resourceVersion":"3"}}}`
	if json.Unmarshal(body, &actual) != nil || json.Unmarshal([]byte(want), &expected) != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatalf("unexpected simulated eviction: %s", body)
	}
	for _, result := range []string{"", "{}", "null", success + success, `{"apiVersion":"v1","kind":"Status","status":"Failure"}`,
		`{"apiVersion":"v1","kind":"Status","status":"Success","code":429}`,
		`{"apiVersion":"v1","kind":"Pod","status":"Success"}`, `{"kind":"Status","status":"Success"}`} {
		t.Setenv("ANSWER", result)
		if preview() == nil {
			t.Fatal("unconfirmed status accepted", result)
		}
	}
	t.Setenv("ANSWER", success)
	t.Setenv("RESULT", "1")
	if preview() == nil {
		t.Fatal("command error ignored")
	}
}
