package kube

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSelectedConfig(t *testing.T) {
	k := Kubectl{Kubeconfig: "/one", Namespace: "cmotion-system"}
	for _, ns := range []string{"", "1-namespace", "production", strings.Repeat("n", 63)} {
		result, err := k.selected("team east\nteam east\n" + ns)
		want := ns
		if ns == "" {
			want = "default"
		}
		if err != nil || result.Namespace != want || result.Context != "team east" || result.Kubeconfig != k.Kubeconfig {
			t.Fatal(result, err)
		}
	}
	for _, bad := range []string{"", "\n\n", "a\nb\nns", "a\na\nfoo\nb", "a\na\nname.space", "a\na\nteam-", "a\na\n" + strings.Repeat("n", 64)} {
		if _, err := k.selected(bad); err == nil {
			t.Fatal("selected invalid context", bad)
		}
	}
	k.Context = "west"
	if _, err := k.selected("east\neast\nproduction"); err == nil {
		t.Fatal("selected different context")
	}
}

func TestResolveOnlyNamespaceAndContext(t *testing.T) {
	dir := t.TempDir()
	script := `#!/bin/sh
set -eu
test "$#" = 6
test "$1 $2 $3" = "config view --minify"
test "$4" = '-o=jsonpath={.current-context}{"\n"}{.contexts[0].name}{"\n"}{.contexts[0].context.namespace}'
test "$5" = "--kubeconfig=/path/plain text"
test "$6" = "--context=selected"
printf 'selected\nselected\nsales'
`
	if err := os.WriteFile(filepath.Join(dir, "kubectl"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	k, err := (Kubectl{Context: "selected", Kubeconfig: "/path/plain text"}).SelectedNamespace(context.Background())
	if err != nil || k.Namespace != "sales" || k.Context != "selected" {
		t.Fatal(k, err)
	}
}
