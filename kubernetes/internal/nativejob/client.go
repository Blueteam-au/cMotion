package nativejob

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
)

var errMismatch = errors.New("unconfirmed NativeMigration identity or status, inspect the original request before continuing")

func Read(ctx context.Context, k Client, name string) (Object, error) {
	var j Object
	if !ValidName(name) || k.Resource(ctx, nil, &j, "get", Resource, name) != nil || !j.Valid() || j.Metadata.Name != name {
		return Object{}, errMismatch
	}
	return j, nil
}

// Run submits a single intent. Never retry an ambiguous create as a second
// job. Print its name before the first write so a lost response is recoverable.
func Run(ctx context.Context, k Client, cmd kube.Command, include VolumeOptions, out, log io.Writer) error {
	s, err := prepare(ctx, k, cmd.Name, cmd.To, include)
	if err != nil {
		return err
	}
	if cmd.Action == "move" && s.Action != "Move" || cmd.Action == "evacuate" && s.Action != "Evacuate" || cmd.Action != "move" && cmd.Action != "evacuate" {
		return errScope
	}
	var suffix [16]byte
	rand.Read(suffix[:])
	j := Object{APIVersion: Version, Kind: Kind, Metadata: kube.Metadata{Namespace: Namespace, Name: fmt.Sprintf("native-%x", suffix)}, Spec: s}
	if cmd.DryRun {
		return json.NewEncoder(out).Encode(j)
	}
	return submit(ctx, k, j, cmd.Wait, out, log)
}

func submit(ctx context.Context, k Client, j Object, wait bool, out, log io.Writer) error {
	if _, err := fmt.Fprintf(log, "Submitting nativemigration/%s in %s\n", j.Metadata.Name, Namespace); err != nil {
		return err
	}
	var created Object
	if k.Resource(ctx, j, &created, "create", "--validate=strict", "-f", "-") != nil ||
		!created.Valid() || created.Metadata.Name != j.Metadata.Name || !created.Spec.Equal(j.Spec) || created.Status != nil {
		return errMismatch
	}
	if !wait {
		return json.NewEncoder(out).Encode(created)
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait ended for %s, submission remains active: %w", j.Metadata.Name, ctx.Err())
		case <-ticker.C:
			current, err := Read(ctx, k, j.Metadata.Name)
			if err != nil || !created.Same(current) {
				return errMismatch
			}
			if current.Status == nil || current.Status.Phase == "Running" {
				continue
			}
			if err = json.NewEncoder(out).Encode(current); err != nil {
				return err
			}
			if !current.Status.Verified {
				return fmt.Errorf("native request ended in %s", current.Status.Phase)
			}
			return nil
		}
	}
}

// Publish may reconcile a lost acknowledgment, but never retries a write
// against another resourceVersion or replaces a terminal status.
func Publish(ctx context.Context, k Client, j Object, s Status) (Object, error) {
	if !j.Valid() || !s.Valid(j.Spec) {
		return Object{}, errMismatch
	}
	if reflect.DeepEqual(j.Status, &s) {
		return j, nil
	}
	if j.Status == nil && s.Phase != "Running" && s.Phase != "Refused" ||
		j.Status != nil && (j.Status.Phase != "Running" || s.Phase == "Running") {
		return Object{}, errMismatch
	}
	patch, err := kube.StatusPatch(j.Metadata, s)
	if err != nil {
		return Object{}, err
	}
	var result Object
	if err = k.Resource(ctx, nil, &result, "patch", Resource, j.Metadata.Name, "--subresource=status", "--type=json", "-p", string(patch)); err != nil {
		result, err = Read(ctx, k, j.Metadata.Name)
	}
	if err != nil || !j.Same(result) || result.Metadata.Version == j.Metadata.Version || !reflect.DeepEqual(result.Status, &s) {
		return Object{}, errMismatch
	}
	return result, nil
}
