package kube

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/observation"
)

// There is deliberately no live mode. Require dry run both in the v1 API
// request and in the nested delete options. Kubernetes checks that they
// agree. Only an exact StatusSuccess can support a positive observation.
func (k Kubectl) PreviewEviction(ctx context.Context, namespace, name, uid, version string) error {
	if len(namespace) > 63 || strings.Contains(namespace, ".") || !observation.Name(namespace) ||
		!observation.Name(name) || strings.TrimSpace(uid) == "" || strings.TrimSpace(version) == "" {
		return errors.New("missing or invalid eviction identity")
	}
	k.Namespace = namespace
	path := "/api/v1/namespaces/" + namespace + "/pods/" + name + "/eviction?dryRun=All&fieldValidation=Strict"
	input := map[string]any{
		"apiVersion": "policy/v1", "kind": "Eviction",
		"metadata": map[string]string{"name": name, "namespace": namespace},
		"deleteOptions": map[string]any{"dryRun": []string{"All"},
			"preconditions": map[string]string{"uid": uid, "resourceVersion": version}},
	}
	var status struct {
		APIVersion, Kind, Status, Reason string
		Code                             int
	}
	// Raw kubectl requests print the response directly. Do not pass the
	// client-side output format or any value from kubectl stderr through.
	if err := k.request(ctx, input, &status, io.Discard, "create", "--raw", path, "-f", "-"); err != nil ||
		status.APIVersion != "v1" || status.Kind != "Status" || status.Status != "Success" || status.Reason != "" ||
		status.Code != 0 && status.Code != 200 && status.Code != 201 {
		return errors.New("eviction dry run unconfirmed")
	}
	return nil
}
