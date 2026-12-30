package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func exportObservation(uid, node, allowed, epoch string) *csifence.Share {
	b := csifence.Binding{ClaimUID: "claim", VolumeUID: "pv", Driver: "nfs.csi.k8s.io", DriverUID: "driver",
		AccessMode: "ReadWriteMany", VolumeKey: tx, FilesystemID: strings.Repeat("d", 64)}
	s := &csifence.Share{Binding: b, Backend: strings.Repeat("f", 64), Epoch: strings.Repeat(epoch, 64),
		NonAttaching: true, Verified: true, Access: []string{}, Aliases: []string{}, Mounts: []csifence.Mount{}, Attachments: []csifence.Attachment{},
		Registrations: map[string]string{"a": "one", "b": "two"}, Consumers: []csifence.Consumer{{PodUID: uid, Node: node, Gated: node == ""}}}
	if node != "" {
		s.Mounts = append(s.Mounts, csifence.Mount{PodUID: uid, Node: node})
	}
	if allowed != "" {
		s.Access = append(s.Access, allowed)
	}
	return s
}

func TestSharedVolumeRecovery(t *testing.T) {
	s := fresh()
	s.Kind, s.Storage, s.SubjectUID, s.Source.Name = "StatefulSet", "nfs", "set", "store-0"
	s.Control = &control{ServiceAccountUID: creatorUID, WebhookUID: webhookUID, WebhookVersion: "1", UID: "set", Name: "store", Revision: "rev", BudgetUID: "budget", Slot: "0"}
	s.ClaimState = stableFixture("nfs")
	s.ShareSource = exportObservation(src.UID, "a", "a", "1")
	s.Binding, _ = json.Marshal(s.ShareSource.Binding)
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	bad := s
	bad.ShareSource = nil
	if bad.start() == nil {
		t.Fatal("no export proof")
	}
	s.Phase = "Evicted"
	s.AdmissionPreview = "preview:" + creatorUID + ":" + tx
	transition(t, &s, "ReleasingStorage", func(n *state) {
		n.SourceRetired = true
		n.StorageCandidate = dst.UID
		n.Admitted = admittedPod{UID: dst.UID, Marker: "controller:" + creatorUID + ":" + tx, Closed: true}
	})
	bad = s
	bad.Phase = "StorageStopped"
	if s.advance(bad) == nil {
		t.Fatal("no release")
	}
	transition(t, &s, "StorageStopped", func(n *state) { n.ShareStopped = exportObservation(dst.UID, "", "", "1") })
	if act, err := s.recovery(); err != nil || act != "complete-eviction" {
		t.Fatal(act, err)
	}
	transition(t, &s, "StartingStorage", nil)
	if _, err := s.recovery(); err == nil {
		t.Fatal("ambiguous external grant")
	}
	bad = s
	bad.Phase, bad.StorageFenced = "ReleasedStorage", true
	bad.ShareGranted = exportObservation(dst.UID, "", "a", "2")
	if s.advance(bad) == nil {
		t.Fatal("old worker still eligible")
	}
	transition(t, &s, "ReleasedStorage", func(n *state) { n.StorageFenced = true; n.ShareGranted = exportObservation(dst.UID, "", "b", "2") })
	bad = s
	bad.Phase, bad.Candidate.Name, bad.Candidate.UID = "Reserved", s.Source.Name, "other"
	if s.advance(bad) == nil {
		t.Fatal("changed claimant")
	}
	transition(t, &s, "Reserved", func(n *state) { n.Candidate.Name, n.Candidate.UID = n.Source.Name, dst.UID })
	transition(t, &s, "SandboxReady", func(n *state) { n.Candidate.ID = dst.ID })
	bad = s
	bad.Phase = "Restoring"
	bad.ShareTarget = exportObservation(dst.UID, "b", "b", "3")
	if s.advance(bad) == nil {
		t.Fatal("unobserved export restart")
	}
	transition(t, &s, "Restoring", func(n *state) { n.ShareTarget = exportObservation(dst.UID, "b", "b", "2") })
}

func TestExportInventoryAndAlias(t *testing.T) {
	s := exportObservation(src.UID, "a", "a", "1")
	o := owner{Storage: "nfs", ClaimState: stableFixture("nfs"), Share: s}
	b := s.Binding
	p := plan.PodPlan{From: "a", Identity: plan.Identity{UID: src.UID}, Volumes: []plan.VolumePlan{{
		Claim: plan.Identity{UID: b.ClaimUID}, Volume: plan.Identity{UID: b.VolumeUID}, Driver: b.Driver,
		ClaimState: stableFixture("nfs"), Strategy: "shared-reuse", Blockers: []string{plan.SharedFence}, PathAudit: &plan.PathAudit{Family: "nfs"},
		Registrations:  []plan.Identity{{Name: "a", UID: "reg-a"}, {Name: "b", UID: "reg-b"}},
		DriverIdentity: &plan.Identity{UID: b.DriverUID}, AccessModes: []string{b.AccessMode}, AliasesAudited: true, AttachRequired: new(bool),
	}}}
	if !o.matchesStorage(p, "b") {
		t.Fatal("legitimate publication rejected")
	}
	p.Volumes[0].PathAudit.Unresolved++
	if o.matchesStorage(p, "b") {
		t.Fatal("unresolved NFS path")
	}
	p.Volumes[0].PathAudit.Unresolved = 0
	p.Volumes[0].Aliases = []plan.Identity{{UID: "alias"}}
	if o.matchesStorage(p, "b") {
		t.Fatal("shared PV alias")
	}
	x := exportObservation("other", "a", "a", "1")
	x.Binding.ClaimUID, x.Binding.VolumeUID, x.Binding.VolumeKey, x.Backend = "claim2", "pv2", strings.Repeat("4", 64), strings.Repeat("5", 64)
	if distinctStorage(s, x) {
		t.Fatal("same physical filesystem")
	}
	x.Binding.FilesystemID = strings.Repeat("6", 64)
	if !distinctStorage(s, x) {
		t.Fatal("separate volumes refused")
	}
}
