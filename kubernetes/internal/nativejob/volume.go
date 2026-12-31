package nativejob

import (
	"context"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// Requesting the same binding is opt-in. Include by itself keeps the
// existing two-claim protocol for local storage.
type VolumeOptions struct {
	Include, RetainLocalClaim bool
}

func localPair(ctx context.Context, k Client, from, to Ref, podUID string, retain bool) ([2]plan.VolumePlan, *localproof.Placement, error) {
	pair := plan.LocalPair{
		Namespace: Namespace, Active: "cmotion-" + from.Name, Standby: "cmotion-" + to.Name,
		Path: localproof.Path, PodUID: podUID,
		From: plan.Identity{Kind: "Node", Name: from.Name, UID: from.UID},
		To:   plan.Identity{Kind: "Node", Name: to.Name, UID: to.UID},
	}
	if retain {
		pair.RetainClaim, pair.Active, pair.Standby = true, localproof.Catalog, localproof.Catalog
	}
	volumes, err := pair.Inspect(ctx, k)
	if err != nil || !retain {
		return volumes, nil, err
	}
	p, err := pair.Placement(ctx, k, plan.ReplicaBinding{Claim: volumes[0].Claim, Volume: volumes[0].Volume})
	return volumes, &p, err
}

func shared(v plan.VolumePlan) bool {
	if v.Driver != "nfs.csi.k8s.io" || v.AttachRequired == nil || *v.AttachRequired || !v.ClaimState.Settled() ||
		!v.AliasesAudited || v.PathAudit == nil || v.PathAudit.Family != "nfs" || v.PathAudit.Unresolved != 0 ||
		len(v.Aliases)+len(v.OtherConsumers)+len(v.Attachments)+len(v.PathAudit.InlinePods) > 0 {
		return false
	}
	return v.Strategy == "unpublish-republish" && slices.Equal(v.Blockers, []string{plan.ReleaseFence}) ||
		v.Strategy == "shared-reuse" && slices.Equal(v.Blockers, []string{plan.SharedFence})
}

// Re-read the actual, bound owner before reporting success. In particular
// the two-claim profile changes bindings. An NFS export and the explicit
// mutable-affinity profile must keep their original ones. Rollbacks must
// keep the old writer.
func (j Object) checkStorage(ctx context.Context, k Client, progress Progress) error {
	s := j.Spec
	if s.RetainsLocalClaim() != (progress.Placement != nil) || s.Attached() != (progress.AttachmentUID != "") {
		return errOwner
	}
	for _, m := range s.Members {
		if m.ClaimUID == "" {
			continue
		}
		active, standby := s.Source, s.Destination
		uid := m.UID
		claim, volume, otherClaim, otherVolume := m.ClaimUID, m.VolumeUID, m.TargetClaimUID, m.TargetVolumeUID
		if progress.Status.Verified {
			active, standby = standby, active
			for _, r := range progress.Status.Moves {
				if r.SourceUID == m.UID {
					uid = r.DestinationUID
				}
			}
			if m.TargetClaimUID != "" {
				claim, volume, otherClaim, otherVolume = otherClaim, otherVolume, claim, volume
			}
		}
		if s.Local() {
			pair, placement, err := localPair(ctx, k, active, standby, uid, s.RetainsLocalClaim())
			if err != nil || pair[0].Claim.UID != claim || pair[0].Volume.UID != volume {
				return errOwner
			}
			if s.RetainsLocalClaim() {
				if placement == nil || *placement != *progress.Placement || pair[0].Claim.Version != m.RetainedClaimVersion ||
					(placement.Version != m.RetainedVolumeVersion) != progress.Status.Verified {
					return errOwner
				}
			} else if pair[1].Claim.UID != otherClaim || pair[1].Volume.UID != otherVolume {
				return errOwner
			}
			continue
		}
		// Both CSI profiles preserve the claim and StatefulSet ordinal.
		r, err := plan.Inspect(ctx, k, plan.Options{Namespace: Namespace, Resource: "pod/" + m.Name, To: standby.Name, AuditVolumes: true})
		if err != nil || len(r.Pods) != 1 || r.Subject.UID != uid || r.Destination.UID != standby.UID {
			return errOwner
		}
		pod := r.Pods[0]
		if pod.FromUID != active.UID || pod.UID != uid || len(pod.Volumes) != 1 {
			return errOwner
		}
		v := pod.Volumes[0]
		if v.Claim.UID != claim || v.Volume.UID != volume {
			return errOwner
		}
		if m.Disk != (DiskScope{}) {
			got, ok := attachedDisk(v, active.Name, standby.Name)
			if !ok || !m.Disk.matches(got, progress.AttachmentUID, progress.Status.Verified) {
				return errOwner
			}
		} else if !shared(v) {
			return errOwner
		}
	}
	return nil
}
