package nativejob

import (
	"context"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func localPair(ctx context.Context, k Client, from, to Ref, podUID string) ([2]plan.VolumePlan, error) {
	pair := plan.LocalPair{
		Namespace: Namespace, Active: "cmotion-" + from.Name, Standby: "cmotion-" + to.Name,
		Path: "/var/lib/cmotion-replica/active", PodUID: podUID,
		From: plan.Identity{Kind: "Node", Name: from.Name, UID: from.UID},
		To:   plan.Identity{Kind: "Node", Name: to.Name, UID: to.UID},
	}
	return pair.Inspect(ctx, k)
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
// a replicated filesystem changes both PV and claim, while an NFS export
// must keep its original binding. Rollbacks must keep the old writer.
func (j Object) checkStorage(ctx context.Context, k Client, progress Progress) error {
	s := j.Spec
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
			if s.Local() {
				claim, volume, otherClaim, otherVolume = otherClaim, otherVolume, claim, volume
			}
		}
		if s.Local() {
			pair, err := localPair(ctx, k, active, standby, uid)
			if err != nil || pair[0].Claim.UID != claim || pair[0].Volume.UID != volume ||
				pair[1].Claim.UID != otherClaim || pair[1].Volume.UID != otherVolume {
				return errOwner
			}
			continue
		}
		// The NFS profile uses one stationary StatefulSet ordinal.
		r, err := plan.Inspect(ctx, k, plan.Options{Namespace: Namespace, Resource: "pod/" + m.Name, To: standby.Name, AuditVolumes: true})
		if err != nil || len(r.Pods) != 1 || r.Subject.UID != uid || r.Destination.UID != standby.UID {
			return errOwner
		}
		pod := r.Pods[0]
		if pod.FromUID != active.UID || pod.UID != uid || len(pod.Volumes) != 1 {
			return errOwner
		}
		v := pod.Volumes[0]
		if !shared(v) || v.Claim.UID != claim || v.Volume.UID != volume {
			return errOwner
		}
	}
	return nil
}
