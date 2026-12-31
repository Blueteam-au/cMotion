package plan

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

// LocalPair describes two independently bound, retained lab filesystems.
// Active and Standby are claim names. A fixed path may occur on both
// workers only with exact, disjoint node affinity. RetainClaim is a
// separate, explicit experiment with one binding and mutable PV affinity.
type LocalPair struct {
	RetainClaim                              bool
	Namespace, Active, Standby, Path, PodUID string
	Pending                                  *Identity
	From, To                                 Identity
}

var errReplica = errors.New("unverified local claim pair, affinity, path, attachment or consumer")

// Inspect requires an isolated pair. A clean API observation never
// replaces the separate host mount and directory identity checks.
func (q LocalPair) Inspect(ctx context.Context, k reader) ([2]VolumePlan, error) {
	var empty [2]VolumePlan
	if !validName(q.Namespace) || !validName(q.Active) || !validName(q.Standby) || (q.Active == q.Standby) != q.RetainClaim ||
		q.PodUID == "" || q.From.Name == q.To.Name || q.From.UID == q.To.UID || q.Path == "" {
		return empty, errReplica
	}
	count := 2
	if q.RetainClaim {
		if q.Namespace != "motion-runtime" || q.Active != localproof.Catalog || q.Path != localproof.Path ||
			(q.From.Name != "worker-a" && q.From.Name != "worker-b") || (q.To.Name != "worker-a" && q.To.Name != "worker-b") {
			return empty, errReplica
		}
		count = 1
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
		len(i.claims) != count || len(volumes) != count || len(i.attachments) != 0 {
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
	var active, pending int
	if r := q.Pending; r != nil && (r.UID == "" || r.UID == q.PodUID || r.Namespace != q.Namespace ||
		r.Version == "" || r.Kind != "Pod" || !replacement.CandidateName(r.Name)) {
		return empty, errReplica
	}
	for _, p := range i.pods {
		if p.Metadata.Namespace != q.Namespace {
			continue
		}
		for _, v := range p.Spec.Volumes {
			if claim := v.PersistentVolumeClaim; claim != nil {
				if claim.ReadOnly || p.Metadata.DeletionTimestamp != "" {
					return empty, errReplica
				}
				switch {
				case claim.ClaimName == q.Active && p.Metadata.UID == q.PodUID &&
					p.Spec.NodeName == q.From.Name && p.Status.Phase == "Running":
					active++
				case q.Pending != nil && ref("Pod", p.Metadata) == *q.Pending && claim.ClaimName == q.Standby &&
					pendingLocal(p, q.To.Name):
					pending++
				default:
					return empty, errReplica
				}
			}
		}
	}
	if active != 1 || pending > 1 || (pending == 1) != (q.Pending != nil) {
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
		if q.RetainClaim {
			if name != v.Volume.Name || v.Volume.UID == v.Claim.UID || v.Volume.Version == "" || v.Claim.Version == "" {
				return empty, errReplica
			}
			return [2]VolumePlan{v, v}, nil
		}
		result[n] = v
	}
	a, b := result[0], result[1]
	if a.Claim.UID == b.Claim.UID || a.Volume.UID == b.Volume.UID || *a.ClaimState != *b.ClaimState {
		return empty, errReplica
	}
	return result, nil
}

func pendingLocal(p pod, to string) bool {
	s, status := p.Spec, p.Status
	if len(s.SchedulingGates) != 1 || len(s.Volumes) != 1 || s.Volumes[0].Name != "data" ||
		s.NodeName != "" || s.NodeSelector[replacement.Hostname] != to || s.RuntimeClassName != "cmotion" ||
		len(p.Metadata.OwnerReferences)+len(p.Metadata.Finalizers) != 0 || status.Phase != "Pending" || status.PodIP != "" ||
		len(status.PodIPs)+len(status.InitContainerStatuses)+len(status.ContainerStatuses) != 0 || ready(status.Conditions) {
		return false
	}
	gate, _ := s.SchedulingGates[0].(map[string]any)
	return len(gate) == 1 && gate["name"] == replacement.Gate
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

func (i inventory) localProposal(row PodPlan) (LocalPair, error) {
	if !i.AuditVolumes || len(row.Volumes) != 1 || row.Volumes[0].Strategy != "local-replication" {
		return LocalPair{}, errReplica
	}
	v := row.Volumes[0]
	pv := i.volumes[v.Volume.Name]
	if pv.Spec.Local == nil || v.Claim.Namespace != i.Namespace {
		return LocalPair{}, errReplica
	}
	q := LocalPair{Namespace: i.Namespace, PodUID: row.UID, Active: v.Claim.Name,
		Standby: i.StandbyClaim, Path: pv.Spec.Local.Path,
		From: ref("Node", i.nodes[row.From].Metadata), To: ref("Node", i.nodes[i.To].Metadata)}
	if i.RetainLocalClaim {
		q.RetainClaim, q.Standby = true, q.Active
	}
	if i.Reservation != "" {
		for _, p := range i.pods {
			if p.Metadata.Name == i.Reservation && p.Metadata.Namespace == i.Namespace {
				if q.Pending != nil {
					return LocalPair{}, errReplica
				}
				id := ref("Pod", p.Metadata)
				q.Pending = &id
			}
		}
		if q.Pending == nil {
			return LocalPair{}, errReplica
		}
	}
	return q, nil
}

func (q LocalPair) bindings(ctx context.Context, k reader) (*[2]ReplicaBinding, *localproof.Placement, error) {
	volumes, err := q.Inspect(ctx, k)
	if err != nil {
		return nil, nil, err
	}
	var pair [2]ReplicaBinding
	for n, v := range volumes {
		if v.Claim.Version == "" || v.Volume.Version == "" {
			return nil, nil, errReplica
		}
		pair[n] = ReplicaBinding{Claim: v.Claim, Volume: v.Volume}
	}
	if !q.RetainClaim {
		return &pair, nil, nil
	}
	p, err := q.Placement(ctx, k, pair[0])
	if err != nil {
		return nil, nil, err
	}
	return &pair, &p, nil
}

// Placement adds the exact affinity and object fingerprint to a recently
// inspected same-claim binding. Presence of an object is not a write permit.
func (q LocalPair) Placement(ctx context.Context, k reader, v ReplicaBinding) (localproof.Placement, error) {
	var raw json.RawMessage
	if !q.RetainClaim || q.Active != localproof.Catalog || q.Active != q.Standby || q.Namespace != "motion-runtime" ||
		get(ctx, k, "persistentvolumes", q.Active, &raw) != nil {
		return localproof.Placement{}, errReplica
	}
	p, err := localproof.ObservePV(raw)
	if err != nil || p.Node != q.From.Name || p.Claim != v.Claim.UID || p.Volume != v.Volume.UID ||
		p.Version != v.Volume.Version || v.Claim.Name != q.Active || v.Volume.Name != q.Active {
		return localproof.Placement{}, errReplica
	}
	return p, nil
}
