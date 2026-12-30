package plan

import (
	"context"
	"errors"
	"slices"
)

// LocalPair describes two independently bound, retained lab filesystems.
// Active and Standby are claim names. A fixed path may occur on both
// workers only with exact, disjoint node affinity.
type LocalPair struct {
	Namespace, Active, Standby, Path, PodUID string
	From, To                                 Identity
}

var errReplica = errors.New("unverified local claim pair, affinity, path, attachment or consumer")

// Inspect requires an isolated pair. A clean API observation never
// replaces the separate host mount and directory identity checks.
func (q LocalPair) Inspect(ctx context.Context, k reader) ([2]VolumePlan, error) {
	var empty [2]VolumePlan
	if !validName(q.Namespace) || !validName(q.Active) || !validName(q.Standby) || q.Active == q.Standby ||
		q.PodUID == "" || q.From.Name == q.To.Name || q.From.UID == q.To.UID || q.Path == "" {
		return empty, errReplica
	}
	i := inventory{Options: Options{AuditVolumes: true, Namespace: q.Namespace, To: q.To.Name}, nodes: map[string]node{}}
	for _, worker := range []Identity{q.From, q.To} {
		var n node
		if worker.Kind != "Node" || worker.UID == "" || get(ctx, k, "node", worker.Name, &n) != nil ||
			n.Metadata.Name != worker.Name || n.Metadata.UID != worker.UID || n.Metadata.DeletionTimestamp != "" ||
			n.Metadata.Labels["kubernetes.io/hostname"] != worker.Name || !ready(n.Status.Conditions) {
			return empty, errReplica
		}
		i.nodes[worker.Name] = n
	}
	var volumes []persistentVolume
	if list(ctx, k, true, "pods", &i.pods) != nil || list(ctx, k, true, "persistentvolumeclaims", &i.claims) != nil ||
		list(ctx, k, false, "persistentvolumes", &volumes) != nil ||
		list(ctx, k, false, "volumeattachments.storage.k8s.io", &i.attachments) != nil ||
		len(i.claims) != 2 || len(volumes) != 2 || len(i.attachments) != 0 {
		return empty, errReplica
	}
	i.volumes = map[string]persistentVolume{}
	for _, pv := range volumes {
		i.volumes[pv.Metadata.Name] = pv
	}
	return q.compare(i)
}

func (q LocalPair) compare(i inventory) ([2]VolumePlan, error) {
	var result, empty [2]VolumePlan
	users := 0
	for _, p := range i.pods {
		if p.Metadata.Namespace != q.Namespace {
			continue
		}
		for _, v := range p.Spec.Volumes {
			if claim := v.PersistentVolumeClaim; claim != nil {
				if claim.ClaimName != q.Active || claim.ReadOnly || p.Metadata.UID != q.PodUID ||
					p.Spec.NodeName != q.From.Name || p.Metadata.DeletionTimestamp != "" || p.Status.Phase != "Running" {
					return empty, errReplica
				}
				users++
			}
		}
	}
	if users != 1 {
		return empty, errReplica
	}
	for n, worker := range []Identity{q.From, q.To} {
		name := []string{q.Active, q.Standby}[n]
		var c claim
		for _, candidate := range i.claims {
			if candidate.Metadata.Name == name && candidate.Metadata.Namespace == q.Namespace {
				c = candidate
			}
		}
		pv := i.volumes[c.Spec.VolumeName]
		spec := pv.Spec
		state := claimState(c, pv)
		if !boundVolume(c, pv) || spec.Local == nil || spec.Local.Path != q.Path ||
			spec.CSI != nil || spec.NFS != nil || spec.HostPath != nil || spec.AWSElasticBlockStore != nil ||
			spec.PersistentVolumeReclaimPolicy != "Retain" || spec.StorageClassName != "" || len(spec.MountOptions) != 0 ||
			c.Spec.VolumeMode != "Filesystem" || spec.VolumeMode != "Filesystem" || c.Spec.DataSource != nil || c.Spec.DataSourceRef != nil ||
			!slices.Equal(c.Spec.AccessModes, []string{"ReadWriteOnce"}) || !state.Settled() ||
			state.RequestedBytes != state.VolumeBytes || state.Attributes != "none" || state.Health != "unreported" ||
			!replicaAffinity(spec.NodeAffinity.Required, worker.Name) {
			return empty, errReplica
		}
		v := VolumePlan{Strategy: "local-replication", Claim: ref("PersistentVolumeClaim", c.Metadata), Volume: ref("PersistentVolume", pv.Metadata), ClaimState: state}
		i.auditAliases(pv, worker.Name, &v)
		if !v.AliasesAudited || len(v.Blockers) > 0 || v.PathAudit == nil || v.PathAudit.Family != "local" {
			return empty, errReplica
		}
		result[n] = v
	}
	a, b := result[0], result[1]
	if a.Claim.UID == b.Claim.UID || a.Volume.UID == b.Volume.UID || *a.ClaimState != *b.ClaimState {
		return empty, errReplica
	}
	return result, nil
}

func replicaAffinity(req *terms, worker string) bool {
	if req == nil || len(req.NodeSelectorTerms) != 1 {
		return false
	}
	t := req.NodeSelectorTerms[0]
	if len(t.MatchFields) > 0 || len(t.MatchExpressions) != 1 {
		return false
	}
	x := t.MatchExpressions[0]
	return x.Key == "kubernetes.io/hostname" && x.Operator == "In" && slices.Equal(x.Values, []string{worker})
}
