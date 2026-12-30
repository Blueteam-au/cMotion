package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"time"
)

// Use the installed kubectl for discovery, TLS, refresh and context
// selection. The controller uses an explicit, locally trusted kubeconfig.
type Kubectl struct {
	Namespace, Kubeconfig, Context string
}

func (k Kubectl) run(ctx context.Context, input, result any, args ...string) error {
	return k.execute(ctx, input, result, os.Stderr, args...)
}

// PreviewPod always uses server-side dry run. A webhook or validation
// diagnostic may echo private fields. Keep stderr out of the report.
func (k Kubectl) PreviewPod(ctx context.Context, manifest json.RawMessage) (json.RawMessage, error) {
	var out json.RawMessage
	if err := k.execute(ctx, manifest, &out, io.Discard, "create", "--dry-run=server", "--validate=strict", "-f", "-"); err != nil {
		return nil, errors.New("server dry run failed")
	}
	return out, nil
}

func (k Kubectl) execute(ctx context.Context, input, result any, diagnostics io.Writer, args ...string) error {
	return k.request(ctx, input, result, diagnostics, append(args, "-o=json")...)
}

func (k Kubectl) request(ctx context.Context, input, result any, diagnostics io.Writer, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	options := []string{"--request-timeout=10s", "--namespace=" + k.Namespace}
	if k.Kubeconfig != "" {
		options = append(options, "--kubeconfig="+k.Kubeconfig)
	}
	if k.Context != "" {
		options = append(options, "--context="+k.Context)
	}
	cmd := exec.CommandContext(ctx, "kubectl", append(options, args...)...)
	cmd.Stderr = diagnostics
	cmd.WaitDelay = 2 * time.Second
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		cmd.Stdin = bytes.NewReader(data)
	}
	raw, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("kubectl %s: %w", args[0], err)
	}
	return json.Unmarshal(raw, result)
}

func (k Kubectl) Workloads(ctx context.Context) ([]Workload, error) {
	var list struct {
		Items []Workload `json:"items"`
	}
	err := k.run(ctx, nil, &list, "get", workloads)
	return list.Items, err
}

func (k Kubectl) Migrations(ctx context.Context) ([]Migration, error) {
	var list struct {
		Items []Migration `json:"items"`
	}
	err := k.run(ctx, nil, &list, "get", migrations)
	return list.Items, err
}

func (k Kubectl) Create(ctx context.Context, m Migration) (Migration, error) {
	var result Migration
	err := k.run(ctx, m, &result, "create", "-f", "-")
	return result, err
}

func (k Kubectl) Get(ctx context.Context, name string) (Migration, error) {
	var result Migration
	err := k.run(ctx, nil, &result, "get", migrations, name)
	return result, err
}

// JSON Patch tests and replacement of the whole status are atomic on the
// API server, including when a resource is deleted and its name reused.
func statusPatch(meta Metadata, status any) ([]byte, error) {
	if meta.Name == "" || meta.UID == "" || meta.Version == "" {
		return nil, errors.New("missing object identity or resourceVersion")
	}
	return json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": meta.UID},
		{"op": "test", "path": "/metadata/resourceVersion", "value": meta.Version},
		{"op": "add", "path": "/status", "value": status},
	})
}

func (k Kubectl) patch(ctx context.Context, resource string, meta Metadata, status, result any) error {
	data, err := statusPatch(meta, status)
	if err != nil {
		return err
	}
	return k.run(ctx, nil, result, "patch", resource, meta.Name, "--subresource=status", "--type=json", "-p", string(data))
}

func (k Kubectl) Publish(ctx context.Context, w Workload, status WorkloadStatus) (Workload, error) {
	var updated Workload
	if err := k.patch(ctx, workloads, w.Metadata, status, &updated); err != nil {
		return Workload{}, err
	}
	if updated.Status != status || updated.Metadata.UID != w.Metadata.UID ||
		updated.Metadata.Generation != w.Metadata.Generation || updated.Metadata.Deleted != nil {
		return Workload{}, errors.New("API did not confirm workload status")
	}
	return updated, nil
}

func (k Kubectl) SetStatus(ctx context.Context, m Migration, status Status) (Migration, error) {
	var updated Migration
	err := k.patch(ctx, migrations, m.Metadata, status, &updated)
	return updated, err
}

// Resource executes a JSON operation using the same context as the plugin.
func (k Kubectl) Resource(ctx context.Context, input, result any, args ...string) error {
	return k.run(ctx, input, result, args...)
}

// Exec opens a binary stdin/stdout stream to the lab supervisor.
func (k Kubectl) Exec(ctx context.Context, pod string) *exec.Cmd {
	args := []string{"--namespace=" + k.Namespace}
	if k.Kubeconfig != "" {
		args = append(args, "--kubeconfig="+k.Kubeconfig)
	}
	if k.Context != "" {
		args = append(args, "--context="+k.Context)
	}
	return exec.CommandContext(ctx, "kubectl", append(args, "exec", "-i", pod, "--", "/motion", "bridge")...)
}
