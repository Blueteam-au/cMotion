package main

import "testing"

const creatorUID = "11111111-1111-1111-1111-111111111111"
const webhookUID = "22222222-2222-2222-2222-222222222222"

func TestAdmissionEvidence(t *testing.T) {
	initial := paired()
	if !initial.initialAdmission() {
		t.Fatal("missing controller identity")
	}
	for _, edit := range []func(*state){
		func(s *state) { s.Control.ServiceAccountUID = "" },
		func(s *state) { s.Control.WebhookVersion = "" },
		func(s *state) { s.Control.WebhookUID = creatorUID },
		func(s *state) { s.AdmissionPreview = "preview" },
		func(s *state) { s.Admitted.UID = "early" },
	} {
		n := paired()
		edit(&n)
		if n.start() == nil {
			t.Fatal("invalid admission reservation")
		}
	}
	n := initial
	n.Phase = "Copying"
	n.AdmissionPreview = "preview:" + creatorUID + ":" + tx
	if !initial.checkAdmission(n) {
		t.Fatal("missing server preview")
	}
	initial = n
	n.AdmissionPreview = ""
	if initial.checkAdmission(n) {
		t.Fatal("preview was lost")
	}
	initial.Phase = "Evicted"
	n = initial
	n.Phase = "Reserved"
	n.Candidate.UID = dst.UID
	n.Admitted = admittedPod{UID: dst.UID, Marker: "controller:" + creatorUID + ":" + tx, Closed: true}
	if !initial.checkAdmission(n) {
		t.Fatal("matching replacement refused")
	}
	for _, edit := range []func(*state){
		func(s *state) { s.Admitted.Marker = s.AdmissionPreview },
		func(s *state) { s.Admitted.Marker = "controller:" + webhookUID + ":" + tx },
		func(s *state) { s.Admitted.UID = src.UID },
		func(s *state) { s.Admitted.Closed = false },
		func(s *state) { s.Candidate.UID = "wrong" },
		func(s *state) { s.Admitted = admittedPod{} },
	} {
		bad := n
		edit(&bad)
		if initial.checkAdmission(bad) {
			t.Fatal("wrong creator or reserved UID")
		}
	}
	initial = n
	n.Admitted.Marker = n.AdmissionPreview
	if initial.checkAdmission(n) {
		t.Fatal("changed after reservation")
	}
	s := fresh()
	s.AdmissionPreview = "forged"
	if s.start() == nil {
		t.Fatal("a standalone Pod has no controller")
	}
}
