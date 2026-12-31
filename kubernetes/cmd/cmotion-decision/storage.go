package main

import (
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// These are the exact capacities used by the private fixtures. General
// planning also accepts overprovisioned disks with matching PVC and PV
// capacities. No lab profile currently supports a VolumeAttributesClass.
func stableClaim(storage string, c *plan.ClaimState) bool {
	var bytes int64
	switch storage {
	case "none":
		return c == nil
	case "nfs", "local":
		bytes = 1 << 30
	case "csi":
		bytes = guestCapacity
	default:
		return false
	}
	return c.Settled() && c.Attributes == "none" && c.RequestedBytes == bytes && c.VolumeBytes == bytes
}

func sameClaim(storage string, previous, current *plan.ClaimState) bool {
	return stableClaim(storage, previous) && stableClaim(storage, current) &&
		(previous == nil || *previous == *current)
}

// Reconcile API declarations with the recorded publication on every
// queue observation, even when the separate mount observer is disabled.
// Only the fixture's one outstanding writer-fence requirement is allowed.
// The actual provider release is still required during the transaction.
func (o owner) matchesStorage(p plan.PodPlan, to string) bool {
	if (o.Share != nil) != (o.Storage == "nfs") || (o.Publication != nil) != (o.Storage == "csi") ||
		(o.LocalBindings != nil) != (o.Storage == "local") {
		return false
	}
	if o.Storage == "none" {
		return len(p.Volumes) == 0
	}
	if len(p.Volumes) != 1 || p.From == "" || p.From == to || to == "" {
		return false
	}
	v := p.Volumes[0]
	if !sameClaim(o.Storage, o.ClaimState, v.ClaimState) || !v.AliasesAudited || len(v.Aliases) != 0 || len(v.OtherConsumers) != 0 || len(v.Blockers) != 1 ||
		len(v.AccessModes) != 1 || v.Claim.UID == "" || v.Volume.UID == "" {
		return false
	}
	switch o.Storage {
	case "local":
		before, after := o.LocalBindings[p.From], o.LocalBindings[to]
		retain := o.Origin.Local.RetainClaim
		if retain != (o.LocalPlacement != nil) || retain && (!o.LocalPlacement.Valid() ||
			o.LocalPlacement.Volume != before.PV || o.LocalPlacement.Claim != before.Claim || o.LocalPlacement.Node != p.From ||
			o.LocalPlacement.Version != v.Volume.Version) {
			return false
		}
		return len(o.LocalBindings) == 2 && before.PV == v.Volume.UID && before.Claim == v.Claim.UID &&
			after.PV != "" && after.Claim != "" && (before.PV == after.PV) == retain && (before.Claim == after.Claim) == retain &&
			v.Volume.Name == o.Origin.Local.pvName(p.From) && v.Claim.Name == v.Volume.Name &&
			v.Driver == "" && v.AttachRequired == nil && len(v.Attachments) == 0 &&
			v.Strategy == "local-replication" && v.AccessModes[0] == "ReadWriteOnce" &&
			v.Blockers[0] == plan.LocalFence && clearPaths(v.PathAudit, "local")
	case "nfs":
		b := o.Share.Binding
		strategy, fence := "unpublish-republish", plan.ReleaseFence
		if b.AccessMode == "ReadWriteMany" {
			strategy, fence = "shared-reuse", plan.SharedFence
		}
		return o.Share.Published(b, p.From, to, p.UID) == nil && matchesBinding(v, b, p.From, to) &&
			!*v.AttachRequired && len(v.Attachments) == 0 && v.Strategy == strategy &&
			v.Blockers[0] == fence && clearPaths(v.PathAudit, "nfs")
	case "csi":
		b := o.Publication.Binding
		if b.StageKey != "" && o.MountScope == nil || o.MountScope != nil && b.StageKey != o.MountScope.StageKey ||
			o.Publication.Published(b, p.From, to, p.UID) != nil || !matchesBinding(v, b, p.From, to) ||
			!*v.AttachRequired || len(v.Attachments) != 1 || v.Strategy != "detach-reattach" ||
			v.Blockers[0] != plan.ReleaseFence || v.PathAudit != nil {
			return false
		}
		a := v.Attachments[0]
		return a.UID == o.Publication.Attachments[0].UID && a.Node == p.From && a.Attached && a.Healthy
	}
	return false
}

func clearPaths(a *plan.PathAudit, family string) bool {
	return a != nil && a.Family == family && a.Unresolved == 0 && len(a.InlinePods) == 0
}

func matchesBinding(v plan.VolumePlan, b csifence.Binding, from, to string) bool {
	if len(v.Registrations) != 2 || v.DriverIdentity == nil || v.AttachRequired == nil ||
		v.Driver != b.Driver || v.DriverIdentity.UID != b.DriverUID || v.AccessModes[0] != b.AccessMode ||
		v.Claim.UID != b.ClaimUID || v.Volume.UID != b.VolumeUID {
		return false
	}
	a, z := v.Registrations[0], v.Registrations[1]
	return a.UID != "" && z.UID != "" && a.UID != z.UID &&
		(a.Name == from && z.Name == to || a.Name == to && z.Name == from)
}

// Reject a contradictory projection even if a caller loses its blocker.
// This check cannot replace the storage observations in the ledger.
func coherentDriverChecks(r plan.Report) bool {
	observed := false
	for _, p := range r.Pods {
		for _, v := range p.Volumes {
			a := v.CSI
			if a == nil {
				if r.CSIAudited && v.AttachRequired != nil {
					return false
				}
				continue
			}
			observed = true
			n := a.Source
			if !r.CSIAudited || v.AttachRequired == nil || !a.SameVersion || !a.SameCapabilities ||
				!n.Identity || !n.Topology || !n.Limit || n != a.Destination {
				return false
			}
			if m := v.Mounts; m != nil && (!m.Matches || m.OtherStages != 0 || m.SourceStages < 0 ||
				m.SourceStages > 1 || n.Stage != (m.SourceStages == 1)) {
				return false
			}
			c := a.Controller
			if c != nil && (c.Publish != *v.AttachRequired || len(c.Publications) != 0) {
				return false
			}
			if q := a.Publication; q != nil && (c == nil || !c.GetVolume || !c.PublishedNodes ||
				q.Abnormal || !q.Matches || !q.CapacityConsistent(v.ClaimState, c.Publish) || c.Publish && q.Nodes != 1 || !c.Publish && q.Nodes != 0) {
				return false
			}
		}
	}
	return observed == r.CSIAudited
}
