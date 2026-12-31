package main

import (
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func stableFixture(storage string) *plan.ClaimState {
	bytes := int64(1 << 30)
	if storage == "csi" {
		bytes = 128 << 20
	}
	return &plan.ClaimState{RequestedBytes: bytes, ReportedBytes: bytes, VolumeBytes: bytes, ResizeClear: true,
		ModificationClear: true, AccessModesMatch: true, ConditionsClear: true, Attributes: "none", Health: "unreported"}
}

func TestEvacuationComparesLocalStorageWithoutMountAudit(t *testing.T) {
	for _, edit := range []func(*plan.VolumePlan){
		nil,
		func(v *plan.VolumePlan) { v.AliasesAudited = false },
		func(v *plan.VolumePlan) { v.Aliases = []plan.Identity{{UID: "other"}} },
		func(v *plan.VolumePlan) { v.OtherConsumers = []plan.Identity{{UID: "other"}} },
		func(v *plan.VolumePlan) { v.Claim.UID = "rebound" },
		func(v *plan.VolumePlan) { v.ClaimState = nil },
		func(v *plan.VolumePlan) { v.ClaimState.RequestedBytes-- },
		func(v *plan.VolumePlan) { v.ClaimState.ResizeClear = false },
		func(v *plan.VolumePlan) { v.ClaimState.VolumeBytes++ },
		func(v *plan.VolumePlan) { v.ClaimState.Attributes = "applied" },
		func(v *plan.VolumePlan) { v.ClaimState.Health = "healthy" },
		func(v *plan.VolumePlan) { v.PathAudit = nil },
		func(v *plan.VolumePlan) { v.PathAudit.Family = "nfs" },
		func(v *plan.VolumePlan) { v.PathAudit.Unresolved = 1 },
		func(v *plan.VolumePlan) { v.PathAudit.InlinePods = []plan.Identity{{UID: "pod"}} },
		func(v *plan.VolumePlan) { v.Blockers = append(v.Blockers, "unknown") },
	} {
		l, q := pair()
		o := l.Owners["redis"]
		o.Storage = "local"
		o.ClaimState = stableFixture("local")
		o.LocalBindings = map[string]localBinding{"a": {"pv-a", "claim-a"}, "b": {"pv-b", "claim-b"}}
		l.Owners["redis"] = o
		p := &q.Inventory.Pods[0]
		p.Volumes = []plan.VolumePlan{{
			ClaimState: stableFixture("local"), Strategy: "local-replication", AccessModes: []string{"ReadWriteOnce"}, AliasesAudited: true,
			Claim: plan.Identity{Name: "cmotion-a", UID: "claim-a"}, Volume: plan.Identity{Name: "cmotion-a", UID: "pv-a"},
			Blockers: []string{plan.LocalFence}, PathAudit: &plan.PathAudit{Family: "local"},
		}}
		if edit != nil {
			edit(&p.Volumes[0])
		}
		_, err := l.observe(q)
		if (err != nil) != (edit != nil) || err != nil && len(l.Evacuations) != 0 {
			t.Fatal("incorrect local storage decision", err, p.Volumes)
		}
	}
	l, q := pair()
	q.Inventory.Pods[0].Volumes = []plan.VolumePlan{{}}
	if _, err := l.observe(q); err == nil {
		t.Fatal("unexpected new volume")
	}
}

func TestAttachedVolumeQueueEvidence(t *testing.T) {
	o := owner{Storage: "csi", ClaimState: stableFixture("csi"), Publication: diskObservation("a", "pod", "va", 1)}
	for _, edit := range []func(*plan.VolumePlan){
		nil,
		func(v *plan.VolumePlan) { v.Claim.UID = "different" },
		func(v *plan.VolumePlan) { v.Volume.UID = "different" },
		func(v *plan.VolumePlan) { v.DriverIdentity = nil },
		func(v *plan.VolumePlan) { v.Registrations[0].Name = "unknown" },
		func(v *plan.VolumePlan) { v.Registrations[0].UID = "reg-b" },
		func(v *plan.VolumePlan) { v.AttachRequired = nil },
		func(v *plan.VolumePlan) { v.Attachments[0].UID = "other" },
		func(v *plan.VolumePlan) { v.Attachments[0].Node = "b" },
		func(v *plan.VolumePlan) { v.Attachments[0].Healthy = false },
		func(v *plan.VolumePlan) { v.PathAudit = &plan.PathAudit{Family: "nfs"} },
	} {
		required := true
		p := plan.PodPlan{From: "a", Identity: plan.Identity{UID: "pod"}, Volumes: []plan.VolumePlan{{
			Claim: plan.Identity{UID: "claim"}, Volume: plan.Identity{UID: "volume"}, Driver: "disk",
			ClaimState: stableFixture("csi"), Strategy: "detach-reattach", AccessModes: []string{"ReadWriteOncePod"}, AliasesAudited: true,
			DriverIdentity: &plan.Identity{UID: "driver"}, AttachRequired: &required, Blockers: []string{plan.ReleaseFence},
			Registrations: []plan.Identity{{Name: "a", UID: "reg-a"}, {Name: "b", UID: "reg-b"}},
			Attachments:   []plan.Attachment{{Identity: plan.Identity{UID: "va"}, Node: "a", Healthy: true, Attached: true}},
		}}}
		if edit != nil {
			edit(&p.Volumes[0])
		}
		if o.matchesStorage(p, "b") != (edit == nil) {
			t.Fatal("incorrect CSI publication decision", p.Volumes)
		}
	}
}

func TestDriverProjectionInQueue(t *testing.T) {
	for _, edit := range []func(*plan.CSIAudit){
		nil, func(a *plan.CSIAudit) { a.SameVersion = false },
		func(a *plan.CSIAudit) { a.Destination.Identity = false },
		func(a *plan.CSIAudit) { a.Destination.VolumeMountGroup = true },
		func(a *plan.CSIAudit) { a.Source.Topology = false },
		func(a *plan.CSIAudit) { a.Controller = nil },
		func(a *plan.CSIAudit) { a.Controller.Publish = false },
		func(a *plan.CSIAudit) { a.Controller.GetVolume = false },
		func(a *plan.CSIAudit) { a.Publication.CapacityBytes++ },
		func(a *plan.CSIAudit) { a.Publication.Capacity = "unknown" },
		func(a *plan.CSIAudit) { a.Publication.Nodes++ },
		func(a *plan.CSIAudit) { a.Publication.Abnormal = true },
		func(a *plan.CSIAudit) { a.Publication.Matches = false },
	} {
		attach := true
		node := plan.CSINodeCheck{Identity: true, Topology: true, Limit: true}
		a := &plan.CSIAudit{SameVersion: true, SameCapabilities: true, Source: node, Destination: node,
			Controller:  &csistatus.Controller{Publish: true, GetVolume: true, PublishedNodes: true},
			Publication: &plan.CSIComparison{Nodes: 1, Matches: true, Capacity: "matches-pv", CapacityBytes: 128 << 20}}
		report := plan.Report{CSIAudited: true, Pods: []plan.PodPlan{{Volumes: []plan.VolumePlan{{ClaimState: stableFixture("csi"), CSI: a, AttachRequired: &attach}}}}}
		if edit != nil {
			edit(a)
		}
		if coherentDriverChecks(report) != (edit == nil) {
			t.Fatal("wrong driver comparison", a)
		}
		report.CSIAudited = false
		if coherentDriverChecks(report) {
			t.Fatal("unreported observation")
		}
		report.CSIAudited = true
		report.Pods[0].Volumes[0].CSI = nil
		if coherentDriverChecks(report) {
			t.Fatal("missing comparison")
		}
	}
}

func TestClaimComparisonRequiredOnDisk(t *testing.T) {
	for _, storage := range []string{"csi", "local", "nfs"} {
		proof := stableFixture(storage)
		if !sameClaim(storage, proof, stableFixture(storage)) || sameClaim(storage, proof, nil) ||
			stableClaim("none", proof) || stableClaim("", nil) {
			t.Fatal("incomplete claim checks")
		}
		stale := *proof
		stale.ResizeClear = false
		for _, candidate := range []*plan.ClaimState{nil, &stale} {
			s := state{Storage: storage, Phase: "Frozen", ClaimState: candidate}
			if _, err := s.recovery(); err == nil {
				t.Fatal(storage, "recovery uses unsettled claim")
			}
		}
		changed := *proof
		changed.AllocationObserved = true
		changed.AllocatedBytes = changed.VolumeBytes
		if !changed.Settled() || sameClaim(storage, proof, &changed) {
			t.Fatal(storage, "ignored stale capacity status")
		}
	}
	s := localStart()
	if s.start() != nil {
		t.Fatal("local baseline rejected")
	}
	s.ClaimState = nil
	if s.start() == nil {
		t.Fatal("unobserved local claim accepted")
	}
}

func TestRefuseStageCapabilityDriftEvenWithCleanProjection(t *testing.T) {
	attached := true
	node := plan.CSINodeCheck{Identity: true, Topology: true, Limit: true, Stage: true}
	a := &plan.CSIAudit{SameVersion: true, SameCapabilities: true, Source: node, Destination: node,
		Controller: &csistatus.Controller{Publish: true}}
	m := &plan.PublicationAudit{Matches: true, SourceWritable: true, Publications: 1, SourceStages: 1}
	report := plan.Report{CSIAudited: true, Pods: []plan.PodPlan{{Volumes: []plan.VolumePlan{{CSI: a, AttachRequired: &attached, Mounts: m}}}}}
	if !coherentDriverChecks(report) {
		t.Fatal("staged publication rejected")
	}
	for _, count := range []int{-1, 0, 2} {
		m.SourceStages = count
		if coherentDriverChecks(report) {
			t.Fatal("staging mismatch accepted")
		}
	}
	m.SourceStages = 1
	a.Source.Stage, a.Destination.Stage = false, false
	if coherentDriverChecks(report) {
		t.Fatal("stage from direct driver")
	}
}
