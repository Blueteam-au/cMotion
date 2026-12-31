package main

import (
	"strings"
	"testing"
)

func TestExecutionLayoutLifetime(t *testing.T) {
	s := importedPod()
	s.LayoutAudited = true
	key := strings.Repeat("d", 64)
	s.Origin.Layout, s.SourceRuntime.Layout = key, key
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	s.Phase = "Paused"
	if s.validLayout() {
		t.Fatal("running observation used as frozen proof")
	}
	s.FrozenLayout = key
	for _, phase := range []string{"Paused", "RollingBack", "RolledBack", "Frozen", "Restoring"} {
		s.Phase = phase
		if !s.validLayout() {
			t.Fatal("missing pause observation", phase)
		}
	}
	s.Candidate.UID, s.Candidate.ID = dst.UID, dst.ID
	s.Destination = dst
	s.DestinationSpec = s.SourceSpec
	s.Phase = "Commit"
	s.StoppedLayout = &stoppedLayout{s.Source.UID, dst.UID, dst.ID, key}
	if s.validLayout() {
		t.Fatal("no running observation")
	}
	s.DestinationRuntime.Layout = key
	s.LayoutComparison = &executionComparison{ProcessLayout: "match", ApplicationContinuity: "unverified"}
	if !s.validLayout() {
		t.Fatal("unrecognized receipt")
	}
	s.Phase = "Committed"
	s.FinalSpec = s.SourceSpec
	if !s.validLayout() {
		t.Fatal("lost terminal proof")
	}
	for i, damage := range []func(*state){
		func(v *state) { v.LayoutAudited = false },
		func(v *state) { v.LayoutComparison = nil },
		func(v *state) {
			v.LayoutComparison = &executionComparison{ProcessLayout: "match", ApplicationContinuity: "verified"}
		},
		func(v *state) { v.FrozenLayout = "" },
		func(v *state) { v.Origin.Layout = "" },
		func(v *state) { v.SourceRuntime.Layout = tx },
		func(v *state) { v.DestinationRuntime.Layout = tx },
		func(v *state) { v.StoppedLayout = nil },
		func(v *state) { v.StoppedLayout.UID = v.Source.UID },
		func(v *state) { v.StoppedLayout.SourceUID = dst.UID },
		func(v *state) { v.StoppedLayout.ID = v.Source.ID },
		func(v *state) { v.StoppedLayout.Digest = tx },
		func(v *state) { v.Candidate.ID = tx },
		func(v *state) { v.Candidate.UID = v.Source.UID },
	} {
		v := s
		proof := *s.StoppedLayout
		v.StoppedLayout = &proof
		damage(&v)
		if _, err := v.recovery(); err == nil || v.validLayout() {
			t.Fatal("lost or misbound proof", i)
		}
	}
}
