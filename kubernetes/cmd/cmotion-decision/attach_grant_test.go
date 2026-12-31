package main

import (
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
)

func TestGrantProfilePinsTheInitialWriter(t *testing.T) {
	s := stagedController()
	s.NativeRequest = &nativejob.Scope{UID: uuid(9)}
	s.MountScope.AuditController = true
	for _, id := range []string{"", s.Source.UID, dst.UID} {
		for _, pin := range []bool{true, false} {
			s.MountScope.PinGrant = pin
			s.CSISource.ClaimantUID = id
			if s.validGrantProfile() != (pin && id == s.Source.UID || !pin && id == "") {
				t.Errorf("unexpected grant profile for pin=%v, claimant=%q", pin, id)
			}
		}
	}
}

func TestReconcileStagedGrantAfterLostReply(t *testing.T) {
	s := stagedController()
	s.Tx = tx
	s.CSISource.ClaimantUID = s.Source.UID
	s.NativeRequest = &nativejob.Scope{UID: uuid(9)}
	s.MountScope.AuditController, s.MountScope.PinGrant = true, true
	s.Phase, s.SourceRetired, s.StorageCandidate = "Detached", true, dst.UID
	s.FrozenLayout = s.Origin.Layout
	s.CSIDetached = diskObservation("", dst.UID, "", 2)
	d := s.CSIDetached
	d.Registrations = s.CSISource.Registrations
	d.Binding = s.CSISource.Binding
	d.Provider.VolumeKey = d.Binding.VolumeKey
	d.Stage = &csifence.Stage{Key: guestDiskStage}
	grant, err := d.GrantFor(s.CSISource, s.Source.Node, s.Target, dst.UID, tx)
	if err != nil {
		t.Fatal(err)
	}
	n := s
	n.Phase = "AllowingAttach"
	if s.checkCSI(n) == nil {
		t.Fatal("allowed attach without intent")
	}
	n.AttachIntent = &grant
	if err = s.checkCSI(n); err != nil {
		t.Fatal(err)
	}
	if action, err := n.recovery(); err != nil || action != "inspect-grant" {
		t.Fatal(action, err)
	}
	for _, mutate := range []func(*state){
		func(m *state) { m.AttachIntent = nil },
		func(m *state) { m.SourceRetired = false },
		func(m *state) { m.StorageCandidate = "another" },
		func(m *state) { m.CSIDetached = nil },
		func(m *state) { m.StorageFenced = true },
		func(m *state) { m.NativeRequest = nil },
		func(m *state) { m.Candidate.UID = dst.UID },
		func(m *state) { m.CSITarget = m.CSISource },
		func(m *state) { m.Tx = "bad" },
		func(m *state) { m.GrantReceipt = &grantReceipt{} },
	} {
		bad := n
		mutate(&bad)
		if s.checkCSI(bad) == nil || bad.inspectGrant() {
			t.Fatal("ambiguous recovery")
		}
	}
	a := n
	a.Phase = "ReleasedStorage"
	a.StorageFenced = true
	if n.checkCSI(a) == nil {
		t.Fatal("missing acknowledgment")
	}
	for _, result := range []string{"created", "existing"} {
		a.GrantReceipt = &grantReceipt{Grant: grant, Empty: d, Result: result}
		if err = n.checkCSI(a); err != nil {
			t.Fatal(err)
		}
	}
	for _, mutate := range []func(*grantReceipt){
		func(r *grantReceipt) { r.Empty = nil },
		func(r *grantReceipt) { r.Empty = s.CSISource },
		func(r *grantReceipt) { r.Grant.Generation++ },
		func(r *grantReceipt) { r.Grant.Transaction = "different" },
		func(r *grantReceipt) { r.Result = "requested" },
	} {
		bad := a
		r := *a.GrantReceipt
		mutate(&r)
		bad.GrantReceipt = &r
		if n.checkCSI(bad) == nil {
			t.Fatal("accepted wrong grant acknowledgment")
		}
	}
	changed := a
	changed.Phase = "Reserved"
	changed.Candidate.UID = dst.UID
	changed.GrantReceipt = nil
	if a.checkCSI(changed) == nil {
		t.Fatal("dropped acknowledgment")
	}
}
