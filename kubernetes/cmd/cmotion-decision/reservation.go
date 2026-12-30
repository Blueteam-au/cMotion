package main

import (
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func (s state) reservationClass() *plan.Identity {
	if s.PodPreview == nil {
		return nil
	}
	return s.PodPreview.Class
}

func (o owner) retainsReservation(s state) bool {
	return o.PodRuntimeClass == nil || reflect.DeepEqual(o.PodRuntimeClass, s.reservationClass())
}

// The optional standalone admission comparison has two independent
// observations. Never use a simulated UID to release a scheduling gate.
func (s state) validReservation() bool {
	dry, live := s.PodPreview, s.PodReservation
	if dry == nil {
		return live == nil
	}
	src, class := dry.Source, dry.Class
	if s.Kind != "Pod" || s.Storage != "none" || s.Group != nil || s.ServiceIsolation || !s.DirectCRI ||
		s.SourceRoutes == nil || src.Kind != "Pod" || src.Namespace == "" || src.Namespace != s.SourceRuntime.CRI.Namespace ||
		src.Name != s.Source.Name || src.UID != s.Source.UID || src.Version == "" ||
		dry.Result != "match" || dry.Comparison == nil || !dry.Comparison.Matches() || dry.Reservation != nil ||
		class == nil || class.Kind != "RuntimeClass" || class.Name != "cmotion" || class.Namespace != "" || class.UID == "" || class.Version == "" {
		return false
	}
	if s.Phase == "Preparing" || s.Phase == "Copying" {
		return live == nil && s.Candidate.UID == ""
	}
	if live == nil || live.Reservation == nil || !txID.MatchString(s.Tx) {
		return false
	}
	pod := live.Reservation
	want := *dry
	want.Reservation = pod
	return reflect.DeepEqual(&want, live) && pod.Kind == "Pod" && pod.Namespace == src.Namespace &&
		pod.Name == "copy-"+s.Tx[:12] && pod.Name == s.Candidate.Name && pod.UID == s.Candidate.UID &&
		pod.UID != "" && pod.UID != src.UID && pod.Version != ""
}

func (s state) preservesReservation(n state) bool {
	return reflect.DeepEqual(s.PodPreview, n.PodPreview) && n.validReservation() &&
		(reflect.DeepEqual(s.PodReservation, n.PodReservation) ||
			s.PodReservation == nil && s.Phase == "Copying" && n.Phase == "Reserved")
}
