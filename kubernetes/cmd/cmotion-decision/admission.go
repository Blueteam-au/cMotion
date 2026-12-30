package main

import "github.com/Blueteam-au/cMotion/kubernetes/internal/admission"

type admittedPod struct {
	UID, Marker string
	Closed      bool
}

func (s state) initialAdmission() bool {
	if s.Admitted != (admittedPod{}) || s.AdmissionPreview != "" {
		return false
	}
	if s.Kind == "Pod" {
		return s.Control == nil
	}
	c := s.Control
	return c != nil && admission.ValidIdentities(c.ServiceAccountUID, c.WebhookUID, c.WebhookVersion)
}

// The source controller preview must be non-persistent. Require a different
// marker on the actual gated replacement before starting any volume transfer
// or authorizing a destination ticket. These observations come from the API.
func (s state) checkAdmission(n state) bool {
	if s.Kind == "Pod" {
		return n.Admitted == (admittedPod{}) && n.AdmissionPreview == ""
	}
	c := s.Control
	if c == nil || !admission.ValidIdentities(c.ServiceAccountUID, c.WebhookUID, c.WebhookVersion) {
		return false
	}
	preview := admission.Marker(c.ServiceAccountUID, s.Tx, true)
	if preview == "" || n.AdmissionPreview != preview || s.Phase != "Preparing" && s.AdmissionPreview != n.AdmissionPreview {
		return false
	}
	if s.Phase == "Evicted" {
		uid := n.Candidate.UID
		if s.Storage == "nfs" || s.Storage == "csi" {
			uid = n.StorageCandidate
		}
		return s.Admitted == (admittedPod{}) && uid != "" && uid != s.Source.UID && n.Admitted.UID == uid && n.Admitted.Closed &&
			n.Admitted.Marker == admission.Marker(c.ServiceAccountUID, s.Tx, false)
	}
	if n.Admitted != s.Admitted {
		return false
	}
	if n.Candidate.UID != "" && n.Candidate.UID != s.Admitted.UID {
		return false
	}
	return n.StorageCandidate == "" || n.StorageCandidate == s.Admitted.UID
}
