package main

import (
	"reflect"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// Only the disposable single-claim NFS profile qualifies these additional
// observations. The server ACL, export epoch and independent mount checks
// remain mandatory even when the node plugin reports no abnormality.
type statsIdentity struct {
	Version, Volume string
}

const statsDriver = "nfs.csi.k8s.io"

func (m mountScope) matchesStats(c *plan.CSIAudit) bool {
	if m.Stats == nil {
		return c == nil || c.Health == nil
	}
	return c != nil && c.Health != nil &&
		*c.Health == (plan.CSIVolumeHealth{Mount: true, Bytes: true, Inodes: true, Status: csistatus.Unreported})
}

func (s state) checkStats(prior *state, now time.Time) bool {
	if s.MountScope == nil || s.MountScope.Stats == nil {
		return s.NodeStats == nil && s.AbsentStatsMs == 0
	}
	pin := s.MountScope.Stats
	if s.Storage != "nfs" || s.ShareSource == nil || s.ShareSource.Binding.Driver != statsDriver || s.Sibling != nil ||
		!txID.MatchString(pin.Volume) || !txID.MatchString(pin.Version) || s.NodeStats == nil {
		return false
	}

	var old map[string]csistatus.Receipt
	var missing float64
	if prior == nil {
		if s.Phase != "Preparing" {
			return false
		}
	} else {
		old, missing = prior.NodeStats, prior.AbsentStatsMs
		for phase, r := range old {
			if !reflect.DeepEqual(s.NodeStats[phase], r) {
				return false
			}
		}
	}
	// The lab must demonstrate that the old publication cannot be
	// sampled after unpublish, including recovery from StorageStopped.
	if s.Phase == "StartingStorage" {
		if prior == nil || prior.Phase != "StorageStopped" || missing != 0 || s.AbsentStatsMs <= 0 || s.AbsentStatsMs > s.DurationMs {
			return false
		}
	} else if s.AbsentStatsMs != missing {
		return false
	}

	worker, pod, needed := s.expectedMount()
	if !needed || worker == "" {
		return len(s.NodeStats) == len(old)
	}
	r, ok := s.NodeStats[s.Phase]
	mounts := s.MountChecks[s.Phase]
	if !ok || len(s.NodeStats) != len(old)+1 || len(mounts) != 2 || !r.Fresh(now) || r.Driver != statsDriver || r.Version != pin.Version {
		return false
	}
	for _, earlier := range old {
		if earlier.ObservedAtMS >= r.ObservedAtMS {
			return false
		}
	}
	n := r.Node
	if n == nil || n.Name != worker || n.ID != csistatus.NodeID(worker) || n.Stage || !n.SingleNodeMultiWriter ||
		n.VolumeMountGroup || n.Limit != 0 || n.Topology != "" || n.Health == nil || n.Health.Condition ||
		n.Health.Worker != s.MountScope.Workers[worker] || len(n.Health.Volumes) != 1 {
		return false
	}
	v := s.MountScope.Volumes[worker]
	expected := csistatus.Reading{Pod: mountstate.PodKey(pod), PV: mountstate.VolumeKey(v.Name), Volume: pin.Volume,
		Status: csistatus.Unreported, Bytes: true, Inodes: true}
	if n.Health.Volumes[0] != expected {
		return false
	}
	for _, m := range mounts {
		if m.Node == worker {
			delta := r.ObservedAtMS - m.ObservedAtMS
			return delta >= 0 && delta <= 30000 && m.WorkerKey() == n.Health.Worker
		}
	}
	return false
}
