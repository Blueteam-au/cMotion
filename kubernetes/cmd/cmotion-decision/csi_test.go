package main

import (
	"encoding/json"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
)

func diskObservation(node, pod, uid string, generation uint64) *csifence.Observation {
	b := csifence.Binding{ClaimUID: "claim", VolumeUID: "volume", Driver: "disk", DriverUID: "driver",
		VolumeKey: tx, AccessMode: "ReadWriteOncePod", FilesystemID: "filesystem"}
	o := &csifence.Observation{
		Binding: b, Aliases: []string{}, Registrations: map[string]string{"a": "one", "b": "two"},
		Consumers: []csifence.Consumer{{Node: node, PodUID: pod, Gated: node == ""}},
		Mounts:    []csifence.Mount{}, Attachments: []csifence.Attachment{},
		Provider: csifence.Provider{VolumeKey: tx, Owner: node, Verified: true, Generation: generation},
	}
	if node != "" {
		o.Attachments = append(o.Attachments, csifence.Attachment{Node: node, Healthy: true, UID: uid})
		o.Mounts = append(o.Mounts, csifence.Mount{Node: node, PodUID: pod})
	}
	return o
}

func TestAttachSequence(t *testing.T) {
	s := fresh()
	s.Kind, s.Storage = "StatefulSet", "csi"
	s.Source.Name = "db-0"
	s.SubjectUID = "set"
	s.Control = &control{ServiceAccountUID: creatorUID, WebhookUID: webhookUID, WebhookVersion: "1", UID: "set", Name: "db", Revision: "revision", BudgetUID: "budget", Slot: "0"}
	s.ClaimState = stableFixture("csi")
	s.CSISource = diskObservation("a", src.UID, "first", 1)
	s.Binding, _ = json.Marshal(s.CSISource.Binding)
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	bad := s
	bad.CSISource = nil
	if bad.start() == nil {
		t.Fatal("missing source proof")
	}
	s.Phase = "Evicted"
	s.AdmissionPreview = "preview:" + creatorUID + ":" + tx
	deny := func(next state) {
		t.Helper()
		if s.advance(next) == nil {
			t.Fatalf("allowed transition %s to %s", s.Phase, next.Phase)
		}
	}
	bad = s
	bad.Phase = "ReleasedStorage"
	bad.StorageFenced = true
	deny(bad)
	transition(t, &s, "AwaitingDetach", func(n *state) {
		n.SourceRetired = true
		n.StorageCandidate = dst.UID
		n.Admitted = admittedPod{UID: dst.UID, Marker: "controller:" + creatorUID + ":" + tx, Closed: true}
	})
	bad = s
	bad.Phase = "Detached"
	deny(bad)
	bad.CSIDetached = s.CSISource
	deny(bad)
	transition(t, &s, "Detached", func(n *state) { n.CSIDetached = diskObservation("", dst.UID, "", 2) })
	if action, err := s.recovery(); action != "complete-eviction" || err != nil {
		t.Fatal(action, err)
	}
	transition(t, &s, "AllowingAttach", nil)
	if _, err := s.recovery(); err == nil {
		t.Fatal("ambiguous attach result")
	}
	transition(t, &s, "ReleasedStorage", func(n *state) { n.StorageFenced = true })
	bad = s
	bad.Phase = "Reserved"
	bad.Candidate.UID, bad.Candidate.Name = "other", s.Source.Name
	deny(bad)
	transition(t, &s, "Reserved", func(n *state) { n.Candidate.UID, n.Candidate.Name = dst.UID, s.Source.Name })
	transition(t, &s, "SandboxReady", func(n *state) { n.Candidate.ID = dst.ID })
	bad = s
	bad.Phase = "Restoring"
	deny(bad)
	bad.CSITarget = diskObservation("b", dst.UID, "first", 3)
	deny(bad)
	transition(t, &s, "Restoring", func(n *state) { n.CSITarget = diskObservation("b", dst.UID, "second", 3) })
}
