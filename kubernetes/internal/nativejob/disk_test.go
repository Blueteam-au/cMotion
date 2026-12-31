package nativejob

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func attachedReport() plan.Report {
	s := example().Spec
	ref := func(kind, name string, i int) plan.Identity {
		return plan.Identity{Kind: kind, Name: name, UID: identity(i)}
	}
	owner := ref("StatefulSet", "store", 7)
	owner.Namespace = Namespace
	pod := ref("Pod", "store-0", 1)
	pod.Namespace = Namespace
	required := true
	driver := ref("CSIDriver", DiskDriver, 10)
	v := plan.VolumePlan{Claim: ref("PersistentVolumeClaim", "data-store-0", 8), Volume: ref("PersistentVolume", DiskVolume, 9),
		Driver: DiskDriver, DriverIdentity: &driver, Strategy: "detach-reattach", AttachRequired: &required, AliasesAudited: true,
		AccessModes: []string{"ReadWriteOncePod"}, Blockers: []string{plan.ReleaseFence},
		ClaimState: &plan.ClaimState{RequestedBytes: diskCapacity, ReportedBytes: diskCapacity, VolumeBytes: diskCapacity, AccessModesMatch: true,
			ConditionsClear: true, ResizeClear: true, ModificationClear: true, Attributes: "none", Health: "unreported"},
		Registrations: []plan.Identity{ref("CSINode", "worker-b", 11), ref("CSINode", "worker-a", 12)},
		Attachments:   []plan.Attachment{{Identity: ref("VolumeAttachment", "original", 13), Node: "worker-a", Healthy: true, Attached: true}}}
	p := plan.PodPlan{Identity: pod, From: s.Source.Name, FromUID: s.Source.UID, Owners: []plan.Identity{owner}, Volumes: []plan.VolumePlan{v},
		Containers: []plan.ContainerPlan{{Ready: true}}, Budgets: []plan.Budget{{Identity: ref("PodDisruptionBudget", "store", 14), Current: true, DisruptionsAllowed: 1}}}
	return plan.Report{Scope: Namespace, Subject: owner, Destination: ref("Node", "worker-b", 6), Pods: []plan.PodPlan{p}}
}

func TestAttachedProjection(t *testing.T) {
	read := func(r plan.Report) (Spec, error) {
		return project(r, identity(3), identity(4), VolumeOptions{Include: true}, nil)
	}
	s, err := read(attachedReport())
	if err != nil || !s.Attached() || s.Local() || s.Members[0].Disk != (DiskScope{DriverUID: identity(10), AttachmentUID: identity(13),
		SourceRegistrationUID: identity(12), DestinationRegistrationUID: identity(11), AccessMode: "ReadWriteOncePod"}) {
		t.Fatal(err, s)
	}
	for _, edit := range []func(v *plan.VolumePlan){
		func(v *plan.VolumePlan) { v.Driver = "other" },
		func(v *plan.VolumePlan) { v.DriverIdentity = nil },
		func(v *plan.VolumePlan) { v.Attachments = nil },
		func(v *plan.VolumePlan) { v.Attachments[0].Attached = false },
		func(v *plan.VolumePlan) { v.Attachments[0].Healthy = false },
		func(v *plan.VolumePlan) { v.Attachments[0].Node = "worker-b" },
		func(v *plan.VolumePlan) { v.Registrations[0].Name = "worker-a" },
		func(v *plan.VolumePlan) { v.Registrations[1].UID = v.Claim.UID },
		func(v *plan.VolumePlan) { v.Registrations[1].UID = v.DriverIdentity.UID },
		func(v *plan.VolumePlan) { v.AccessModes[0] = "ReadWriteMany" },
		func(v *plan.VolumePlan) { v.OtherConsumers = []plan.Identity{{Name: "other"}} },
		func(v *plan.VolumePlan) { v.Volume.Name = "another" },
		func(v *plan.VolumePlan) { v.AliasesAudited = false },
		func(v *plan.VolumePlan) { v.ClaimState.ResizeClear = false },
		func(v *plan.VolumePlan) {
			v.ClaimState.RequestedBytes, v.ClaimState.ReportedBytes, v.ClaimState.VolumeBytes = 1, 1, 1
		},
		func(v *plan.VolumePlan) { v.Blockers = nil },
	} {
		r := attachedReport()
		edit(&r.Pods[0].Volumes[0])
		if _, err := read(r); err == nil {
			t.Fatal("unqualified disk accepted")
		}
	}
	for _, edit := range []func(m *Member){
		func(m *Member) { m.Disk.DriverUID = "" },
		func(m *Member) { m.Disk.AttachmentUID = identity(5) },
		func(m *Member) { m.Disk.AccessMode = "ReadWriteMany" },
		func(m *Member) { m.Disk.SourceRegistrationUID = m.Disk.DestinationRegistrationUID },
		func(m *Member) { m.RetainedVolumeVersion, m.RetainedClaimVersion = "11", "12" },
		func(m *Member) { m.TargetVolumeUID, m.TargetClaimUID = identity(17), identity(18) },
	} {
		changed := s
		changed.Members = []Member{s.Members[0]}
		edit(&changed.Members[0])
		if changed.Valid() || s.Equal(changed) {
			t.Fatal("ambiguous scope accepted")
		}
	}
	raw, _ := json.Marshal(example().Spec)
	if strings.Contains(string(raw), "disk") {
		t.Fatal("unrequested disk scope serialized")
	}
}

func TestFinalDiskRequiresRecordedReplacementAttachment(t *testing.T) {
	before, ok := attachedDisk(attachedReport().Pods[0].Volumes[0], "worker-a", "worker-b")
	after := before
	after.SourceRegistrationUID, after.DestinationRegistrationUID = before.DestinationRegistrationUID, before.SourceRegistrationUID
	after.AttachmentUID = identity(17)
	if !ok || !before.matches(after, identity(17), true) || !before.matches(before, before.AttachmentUID, false) ||
		before.matches(after, identity(18), true) || before.matches(before, before.AttachmentUID, true) ||
		before.matches(after, identity(17), false) {
		t.Fatal("wrong attachment result")
	}
	after.DestinationRegistrationUID = identity(21)
	if before.matches(after, identity(17), true) {
		t.Fatal("changed registration")
	}
}
