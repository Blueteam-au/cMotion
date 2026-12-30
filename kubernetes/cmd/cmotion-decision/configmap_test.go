package main

import (
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func TestConfigReceipts(t *testing.T) {
	s := fresh()
	ref := &configuration{UID: "input", Version: "123", Digest: tx, Files: 2, Immutable: true}
	s.OriginalConfig = ref
	if s.start() == nil {
		t.Fatal("missing filesystem digest")
	}
	s.Profile.ConfigDigest = ref.Digest
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []configuration{
		{UID: "input", Version: "123", Digest: tx, Files: 2},
		{UID: "input", Version: "123", Digest: tx, Immutable: true},
		{UID: "input", Digest: tx, Files: 2, Immutable: true},
		{Version: "123", Digest: tx, Files: 2, Immutable: true},
		{UID: "input", Version: "123", Digest: src.ID, Files: 2, Immutable: true},
	} {
		n := s
		n.OriginalConfig = &bad
		if n.start() == nil {
			t.Fatal("unqualified start")
		}
	}
	for _, step := range []struct {
		phase string
		field func(*state) **configuration
	}{
		{"Reserved", func(s *state) **configuration { return &s.ReservedConfig }},
		{"Freezing", func(s *state) **configuration { return &s.FreezingConfig }},
		{"Restoring", func(s *state) **configuration { return &s.RestoreConfig }},
		{"Commit", func(s *state) **configuration { return &s.VerifiedConfig }},
		{"Publishing", func(s *state) **configuration { return &s.PublishingConfig }},
	} {
		n := s
		n.Phase = step.phase
		if s.preservesConfig(n) {
			t.Fatal("missing", step.phase)
		}
		copy := *ref
		copy.UID = "replacement"
		*step.field(&n) = &copy
		if s.preservesConfig(n) {
			t.Fatal("recreated", step.phase)
		}
		copy = *ref
		n.Phase = "Copying"
		if s.preservesConfig(n) {
			t.Fatal("premature", step.phase)
		}
		n.Phase = step.phase
		if !s.preservesConfig(n) {
			t.Fatal("unchanged config rejected", step.phase)
		}
		s = n
	}
	if !s.sealedConfig() {
		t.Fatal("final observations missing")
	}
	s.FreezingConfig = nil
	if s.sealedConfig() {
		t.Fatal("missing source proof")
	}
}

func TestConfigRollbackAndEvacuation(t *testing.T) {
	s := fresh()
	s.Profile.ConfigDigest = tx
	s.OriginalConfig = &configuration{UID: "input", Version: "123", Digest: tx, Files: 2, Immutable: true}
	n := s
	n.Phase = "RollingBack"
	if s.preservesConfig(n) {
		t.Fatal("missing rollback observation")
	}
	n.RollbackConfig = s.OriginalConfig
	if !s.preservesConfig(n) {
		t.Fatal("unchanged rollback observation")
	}
	p := plan.PodPlan{FileInputs: []plan.FileInput{{Kind: "ConfigMap", Volume: "settings", Mounts: 1, ReadOnlyMounts: 1}}}
	o := owner{Config: s.OriginalConfig}
	if !o.matchesInputs(p) || (owner{}).matchesInputs(p) || o.matchesInputs(plan.PodPlan{}) {
		t.Fatal("missing or stale input ledger")
	}
	p.FileInputs[0].Optional = true
	if o.matchesInputs(p) {
		t.Fatal("changed configuration in queue")
	}
}
