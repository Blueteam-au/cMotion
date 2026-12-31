package main

import (
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// The lab has one data volume and no unrelated persistent mounts. The
// scope is pinned on the first source plan and follows the owner on return.
type volumeIdentity struct{ Name, UID, ClaimUID string }
type mountScope struct {
	Stats   *statsIdentity `json:",omitempty"`
	Workers map[string]string
	Volumes map[string]volumeIdentity
}

func (s state) beginMounts() bool {
	m := s.MountScope
	if !s.checkStats(nil, time.Now()) {
		return false
	}
	if m == nil {
		return s.MountChecks == nil
	}
	if s.Storage == "none" || s.Sibling != nil || len(m.Workers) != 2 || len(m.Volumes) != 2 || len(s.MountChecks) != 1 ||
		!s.sampleMounts(nil, time.Now()) {
		return false
	}
	a, b := s.Source.Node, s.Target
	before, after := m.Volumes[a], m.Volumes[b]
	if before.Name == "" || before.UID == "" || before.ClaimUID == "" || after.UID == "" || after.ClaimUID == "" {
		return false
	}
	if s.Storage == "local" {
		pair := s.localBindings()
		if pair == nil {
			return false
		}
		for _, name := range []string{a, b} {
			ref := pair[name]
			if m.Volumes[name] != (volumeIdentity{s.Origin.Local.pvName(name), ref.PV, ref.Claim}) {
				return false
			}
		}
		return true
	}
	var binding csifence.Binding
	return json.Unmarshal(s.Binding, &binding) == nil && before == after && before.UID == binding.VolumeUID && before.ClaimUID == binding.ClaimUID
}

// Each observation is acquired at its named transition. A detach receipt
// recorded before a controller crash never doubles as permission to attach.
func (s state) expectedMount() (worker, uid string, needed bool) {
	switch s.Phase {
	case "Preparing", "Evicting", "RollingBack", "RolledBack":
		return s.Source.Node, s.Source.UID, true
	case "ReleasedStorage":
		return "", "", s.Storage == "local"
	case "RevokingLocal", "LocalRevoked", "RelocatingPV", "ActivatingLocal", "StorageStopped", "StartingStorage", "Detached", "AllowingAttach":
		return "", "", true
	case "Restoring":
		return s.Target, s.Candidate.UID, true
	case "Resuming", "Activated":
		return s.Target, s.Destination.UID, s.SupervisedRelay && s.Storage == "nfs"
	case "Commit", "Publishing", "Committed":
		return s.Target, s.Destination.UID, true
	}
	return "", "", false
}

func (s state) sampleMounts(previous map[string][]mountstate.Receipt, now time.Time) bool {
	worker, uid, needed := s.expectedMount()
	pair := s.MountChecks[s.Phase]
	if !needed || len(pair) != 2 || pair[0].Node == pair[1].Node || pair[0].UID == pair[1].UID ||
		pair[0].Namespace == pair[1].Namespace || worker != "" && uid == "" {
		return false
	}
	delta := pair[0].ObservedAtMS - pair[1].ObservedAtMS
	if delta < -30_000 || delta > 30_000 {
		return false
	}
	for _, row := range pair {
		if row.Node != s.Source.Node && row.Node != s.Target || !row.Fresh(now) || row.WorkerKey() != s.MountScope.Workers[row.Node] {
			return false
		}
		for _, old := range previous {
			for _, item := range old {
				if row.Node == item.Node && row.ObservedAtMS <= item.ObservedAtMS {
					return false
				}
			}
		}
		if row.Node != worker {
			if len(row.Entries) != 0 {
				return false
			}
			continue
		}
		kind := mountstate.CSI
		if s.Storage == "local" {
			kind = mountstate.Local
		}
		volume := s.MountScope.Volumes[row.Node].Name
		if len(row.Entries) != 1 || row.Entries[0] != mountstate.Publication(kind, uid, volume, true) {
			return false
		}
	}
	return true
}

func (s state) checkMounts(n state) bool {
	if !reflect.DeepEqual(s.MountScope, n.MountScope) || !n.checkStats(&s, time.Now()) {
		return false
	}
	if s.MountScope == nil {
		return n.MountChecks == nil
	}
	for stage, earlier := range s.MountChecks {
		if !reflect.DeepEqual(n.MountChecks[stage], earlier) {
			return false
		}
	}
	if _, _, needed := n.expectedMount(); !needed {
		return len(n.MountChecks) == len(s.MountChecks)
	}
	return len(n.MountChecks) == len(s.MountChecks)+1 && n.sampleMounts(s.MountChecks, time.Now())
}

func (e evacuation) auditMounts(l *ledger, r plan.Report) error {
	remaining := 0
	enabled := false
	for j, item := range e.Queue {
		o := l.Owners[item.App]
		m := o.MountScope
		if m == nil {
			continue
		}
		if enabled || !maps.Equal(r.MountWorkers, m.Workers) {
			return errors.New("unexpected mount audit workers or additional data volume")
		}
		enabled = true
		if j >= e.Completed {
			remaining++
		}
	}
	counts := r.Evacuation.Mounts
	if enabled != r.MountsAudited || enabled != (counts != nil) || enabled != (len(r.MountWorkers) > 0) {
		return errors.New("mount audit scope changed")
	}
	if enabled && (counts.Unmatched != 0 || counts.Unclassified != 0 || counts.Stages != 0 || counts.Publications != remaining ||
		counts.NoReportedMounts != (remaining == 0)) {
		return errors.New("residual or missing kubelet publication")
	}
	return nil
}

func (o owner) matchesMounts(row plan.PodPlan) bool {
	if o.MountScope == nil {
		for _, v := range row.Volumes {
			if v.Mounts != nil {
				return false
			}
		}
		return true
	}
	if len(row.Volumes) != 1 {
		return false
	}
	v := row.Volumes[0]
	if !o.MountScope.matchesStats(v.CSI) {
		return false
	}
	return o.MountScope.Volumes[row.From] == (volumeIdentity{v.Volume.Name, v.Volume.UID, v.Claim.UID}) &&
		v.Mounts != nil && *v.Mounts == (plan.PublicationAudit{Matches: true, SourceWritable: true, Publications: 1})
}
