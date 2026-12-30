package main

import (
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func TestEvacuationComparesLocalStorageWithoutMountAudit(t *testing.T) {
	for _, edit := range []func(*plan.VolumePlan){
		nil,
		func(v *plan.VolumePlan) { v.AliasesAudited = false },
		func(v *plan.VolumePlan) { v.Aliases = []plan.Identity{{UID: "other"}} },
		func(v *plan.VolumePlan) { v.OtherConsumers = []plan.Identity{{UID: "other"}} },
		func(v *plan.VolumePlan) { v.Claim.UID = "rebound" },
		func(v *plan.VolumePlan) { v.PathAudit = nil },
		func(v *plan.VolumePlan) { v.PathAudit.Family = "nfs" },
		func(v *plan.VolumePlan) { v.PathAudit.Unresolved = 1 },
		func(v *plan.VolumePlan) { v.PathAudit.InlinePods = []plan.Identity{{UID: "pod"}} },
		func(v *plan.VolumePlan) { v.Blockers = append(v.Blockers, "unknown") },
	} {
		l, q := pair()
		o := l.Owners["redis"]
		o.Storage = "local"
		o.LocalBindings = map[string]localBinding{"a": {"pv-a", "claim-a"}, "b": {"pv-b", "claim-b"}}
		l.Owners["redis"] = o
		p := &q.Inventory.Pods[0]
		p.Volumes = []plan.VolumePlan{{
			Strategy: "local-replication", AccessModes: []string{"ReadWriteOnce"}, AliasesAudited: true,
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
	o := owner{Storage: "csi", Publication: diskObservation("a", "pod", "va", 1)}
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
			Strategy: "detach-reattach", AccessModes: []string{"ReadWriteOncePod"}, AliasesAudited: true,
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
		func(a *plan.CSIAudit) { a.Publication.Nodes++ },
		func(a *plan.CSIAudit) { a.Publication.Abnormal = true },
		func(a *plan.CSIAudit) { a.Publication.Matches = false },
	} {
		attach := true
		node := plan.CSINodeCheck{Identity: true, Topology: true, Limit: true}
		a := &plan.CSIAudit{SameVersion: true, SameCapabilities: true, Source: node, Destination: node,
			Controller:  &csistatus.Controller{Publish: true, GetVolume: true, PublishedNodes: true},
			Publication: &plan.CSIComparison{Nodes: 1, Matches: true}}
		report := plan.Report{CSIAudited: true, Pods: []plan.PodPlan{{Volumes: []plan.VolumePlan{{CSI: a, AttachRequired: &attach}}}}}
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
