package main

import (
	"reflect"
	"slices"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// A selected ControllerGetVolume response is an additional check on an
// attachment. Only the independent provider and mount fences can authorize
// a release. The VM controller runs on worker-a even on the return leg.
const guestCapacity = 128 << 20

func guestController() csistatus.Controller {
	return csistatus.Controller{Publish: true, SingleNodeMultiWriter: true, GetVolume: true, PublishedNodes: true}
}

func (m mountScope) matchesController(a *plan.CSIAudit) bool {
	if !m.AuditController {
		return a == nil || a.Publication == nil
	}
	return a != nil && a.Controller != nil && reflect.DeepEqual(*a.Controller, guestController()) && a.Publication != nil &&
		*a.Publication == (plan.CSIComparison{Matches: true, Nodes: 1, Capacity: "matches-pv", CapacityBytes: guestCapacity})
}

func (s state) checkController(prior *state, now time.Time) bool {
	checks := s.ControllerChecks
	if s.MountScope == nil || !s.MountScope.AuditController {
		return checks == nil
	}
	if s.Storage != "csi" || s.CSISource == nil || !guestMedium(s.CSISource.Binding) ||
		s.MountScope.StageKey != guestDiskStage || s.MountScope.Stats != nil ||
		!stableClaim(s.Storage, s.ClaimState) || checks == nil {
		return false
	}
	var old map[string]csistatus.Receipt
	if prior == nil {
		if s.Phase != "Preparing" {
			return false
		}
	} else {
		old = prior.ControllerChecks
		for phase, r := range old {
			if !reflect.DeepEqual(checks[phase], r) {
				return false
			}
		}
	}
	node, _, needed := s.expectedMount()
	if !needed {
		return len(checks) == len(old)
	}
	r, ok := checks[s.Phase]
	if !ok || len(checks) != len(old)+1 || !r.Fresh(now) || r.Driver != nativejob.DiskDriver ||
		r.Version != csistatus.Version("0.1.0") || r.Controller == nil || len(r.Controller.Publications) != 1 {
		return false
	}
	for _, earlier := range old {
		if earlier.ObservedAtMS >= r.ObservedAtMS {
			return false
		}
	}
	c := *r.Controller
	p := c.Publications[0]
	c.Publications = nil
	var nodes []string
	if node != "" {
		nodes = []string{csistatus.NodeID(node)}
	}
	if !reflect.DeepEqual(c, guestController()) || p.Abnormal || p.CapacityBytes != guestCapacity ||
		p.Volume != csistatus.VolumeID(guestDiskHandle) || !slices.Equal(p.Nodes, nodes) {
		return false
	}
	// Compare times only on the host that served the selected RPC.
	for _, m := range s.MountChecks[s.Phase] {
		if m.Node == "worker-a" {
			delta := r.ObservedAtMS - m.ObservedAtMS
			return delta >= 0 && delta <= 30000 && m.WorkerKey() == s.MountScope.Workers[m.Node]
		}
	}
	return false
}
