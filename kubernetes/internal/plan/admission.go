package plan

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

// Only an explicit standalone admission audit can request this operation.
// A generic inventory reader cannot submit objects to the API server.
type podPreviewer interface {
	PreviewPod(context.Context, json.RawMessage) (json.RawMessage, error)
}

// ReplicaBinding pins a local PVC and its retained PV without publishing
// the underlying worker path. The first member is always the current owner.
type ReplicaBinding struct {
	Claim  Identity `json:"claim"`
	Volume Identity `json:"volume"`
}

type AdmissionAudit struct {
	LocalAffinity *localproof.Placement   `json:"localAffinity,omitempty"`
	Replica       *[2]ReplicaBinding      `json:"replica,omitempty"`
	RestartPolicy string                  `json:"restartPolicy,omitempty"`
	Source        Identity                `json:"source"`
	Reservation   *Identity               `json:"reservation,omitempty"`
	Result        string                  `json:"result"`
	Class         *Identity               `json:"runtimeClass,omitempty"`
	Comparison    *replacement.Comparison `json:"comparison,omitempty"`
}

func (i inventory) preview(ctx context.Context, k reader, selected []pod, r *Report) error {
	api, ok := k.(podPreviewer)
	if !ok && i.AuditAdmission || len(selected) != 1 || len(r.Pods) != 1 || r.Subject.Kind != "Pod" {
		return errors.New("standalone admission preview unavailable")
	}
	p, row := selected[0], &r.Pods[0]
	check := &AdmissionAudit{Result: "ineligible", Source: r.Subject, RestartPolicy: p.Spec.RestartPolicy}
	row.Admission = check
	r.Requirements = append(r.Requirements, "a dry run cannot reserve capacity or prove future admission, verify the actual unscheduled Pod again before releasing its gate")
	block := func(reason string) error {
		row.block(reason)
		r.Blockers = append(r.Blockers, reason)
		return nil
	}
	m, s := p.Metadata, p.Spec
	if row.Strategy != "replace-standalone" || len(m.OwnerReferences) != 0 || len(m.Finalizers) != 0 || m.DeletionTimestamp != "" ||
		m.ResourceVersion == "" || p.Status.Phase != "Running" || !ready(p.Status.Conditions) ||
		row.From == i.To || len(s.Containers) != 1 || len(p.Status.ContainerStatuses) != 1 ||
		len(row.Containers) != 1 || !row.Containers[0].Ready || row.Containers[0].Restarts != 0 ||
		i.nodes[i.To].Metadata.Labels[replacement.Hostname] != i.To {
		return block("admission preview needs a stable standalone Pod and a matching destination hostname label")
	}
	c, status := s.Containers[0], p.Status.ContainerStatuses[0]
	entry := row.Containers[0]
	if c.Name != status.Name || status.State.Running == nil ||
		!(entry.Pinned && c.Image == status.ImageID || entry.CRI == "match" && entry.OCI != nil && entry.OCI.ImageMatch) {
		return block("admission preview needs the exact running digest or matching CRI and OCI evidence")
	}
	var raw json.RawMessage
	if err := get(ctx, k, "pods", m.Name, &raw); err != nil {
		return err
	}
	src := replacement.Source{Name: m.Name, Namespace: m.Namespace, UID: m.UID, Version: m.ResourceVersion,
		Node: s.NodeName, Container: c.Name, Image: status.ImageID, RestartPolicy: s.RestartPolicy}
	name := i.Reservation
	if i.AuditAdmission {
		var suffix [6]byte
		if _, err := rand.Read(suffix[:]); err != nil {
			return err
		}
		name = "copy-" + hex.EncodeToString(suffix[:])
	}
	var candidate replacement.Candidate
	var err error
	var pair LocalPair
	if i.StandbyClaim == "" && !i.RetainLocalClaim {
		candidate, err = replacement.Build(raw, src, i.To, name)
	} else {
		pair, err = i.localProposal(*row)
		if err != nil {
			return block(errReplica.Error())
		}
		check.Replica, check.LocalAffinity, err = pair.bindings(ctx, k)
		if err != nil || check.Replica[0].Claim != row.Volumes[0].Claim || check.Replica[0].Volume != row.Volumes[0].Volume {
			return block(errReplica.Error())
		}
		if pair.RetainClaim {
			r.Requirements = append(r.Requirements, "the lab must verify MutablePVNodeAffinity, retire the old mount and confirm conditional PV placement before releasing this Pod")
			candidate, err = replacement.KeepLocal(raw, src, i.To, name, pair.Active)
		} else {
			candidate, err = replacement.BuildLocal(raw, src, i.To, name, pair.Active, pair.Standby)
		}
	}
	if err != nil {
		return block(err.Error())
	}
	var class struct {
		Metadata meta
		Handler  string
	}
	const classes = "runtimeclasses.node.k8s.io"
	if err = get(ctx, k, classes, "cmotion", &class); err != nil {
		return err
	}
	cm := class.Metadata
	if cm.Name != "cmotion" || cm.UID == "" || cm.ResourceVersion == "" || cm.DeletionTimestamp != "" || class.Handler != "cmotion" {
		return block("missing or changing cmotion RuntimeClass or handler")
	}
	refClass := ref("RuntimeClass", cm)
	check.Class = &refClass
	var actual json.RawMessage
	if i.AuditAdmission {
		input, err := candidate.Request()
		if err != nil {
			return err
		}
		actual, err = api.PreviewPod(ctx, input)
		if err != nil {
			check.Result = "unavailable"
			return block("Pod admission dry run failed, check create access, quota, webhooks and API support")
		}
	} else {
		if err := get(ctx, k, "pods", name, &actual); err != nil {
			return err
		}
		var reserved pod
		if json.Unmarshal(actual, &reserved) != nil || reserved.Metadata.ResourceVersion == "" || reserved.Status.Phase != "Pending" ||
			reserved.Status.PodIP != "" || len(reserved.Status.PodIPs) != 0 || len(reserved.Status.ContainerStatuses) != 0 ||
			len(reserved.Status.InitContainerStatuses) != 0 || ready(reserved.Status.Conditions) {
			return block("expected an unscheduled, pending copy with no container or network assignment")
		}
		copyRef := ref("Pod", reserved.Metadata)
		check.Reservation = &copyRef
	}
	comparison := candidate.Compare(actual)
	check.Comparison = &comparison
	if !comparison.Matches() {
		check.Result = "changed"
		return block("admission changed the proposed Pod identity, metadata or spec")
	}
	// A dry run may be slow. Reject a source or RuntimeClass that changed
	// while it was being evaluated, even when the returned spec matched.
	for _, object := range []struct {
		resource string
		expected Identity
	}{
		{"pods", r.Subject}, {classes, refClass},
	} {
		var after struct{ Metadata meta }
		if err = get(ctx, k, object.resource, object.expected.Name, &after); err != nil {
			return err
		}
		if after.Metadata.DeletionTimestamp != "" || ref(object.expected.Kind, after.Metadata) != object.expected {
			check.Result = "stale"
			return block("source Pod or RuntimeClass changed during admission inspection")
		}
	}
	if check.Replica != nil {
		current, placement, err := pair.bindings(ctx, k)
		if err != nil || *current != *check.Replica || !reflect.DeepEqual(placement, check.LocalAffinity) ||
			check.Reservation != nil && (pair.Pending == nil || *pair.Pending != *check.Reservation) {
			check.Result = "stale"
			return block("local claim, retained PV or gated Pod changed during admission inspection")
		}
	}
	check.Result = "match"
	return nil
}
