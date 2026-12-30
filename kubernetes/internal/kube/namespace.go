package kube

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

var namespaceLabel = regexp.MustCompile("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")

// SelectedNamespace pins the context and namespace of a read-only check
// when the caller omits -n. Request only these names. Credentials and
// cluster connection settings stay inside kubectl.
func (k Kubectl) SelectedNamespace(ctx context.Context) (Kubectl, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	args := []string{"config", "view", "--minify", `-o=jsonpath={.current-context}{"\n"}{.contexts[0].name}{"\n"}{.contexts[0].context.namespace}`}
	if k.Kubeconfig != "" {
		args = append(args, "--kubeconfig="+k.Kubeconfig)
	}
	if k.Context != "" {
		args = append(args, "--context="+k.Context)
	}
	cmd := exec.CommandContext(ctx, "kubectl", args...)
	cmd.WaitDelay = 2 * time.Second
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return Kubectl{}, fmt.Errorf("read selected kubectl namespace: %w", err)
	}
	return k.selected(string(out))
}

func (k Kubectl) selected(output string) (Kubectl, error) {
	parts := strings.Split(output, "\n")
	if len(parts) != 3 || strings.TrimSpace(parts[0]) == "" || strings.ContainsAny(output, "\r\x00") ||
		parts[0] != parts[1] || k.Context != "" && parts[0] != k.Context {
		return Kubectl{}, errors.New("ambiguous kubectl context, specify --context and --namespace")
	}
	k.Context, k.Namespace = parts[0], parts[2]
	if k.Namespace == "" {
		k.Namespace = "default"
	}
	if !namespaceLabel.MatchString(k.Namespace) {
		return Kubectl{}, errors.New("invalid namespace in selected kubectl context")
	}
	return k, nil
}
