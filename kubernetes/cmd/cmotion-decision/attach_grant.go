package main

import (
	"errors"
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
)

// The guest provider can install a grant once per generation and read it
// back without attaching. The candidate stays unscheduled throughout.
type grantReceipt struct {
	Grant  csifence.AttachGrant
	Empty  *csifence.Observation
	Result string
}

func (s state) pinsGrant() bool {
	return s.MountScope != nil && s.MountScope.PinGrant
}

func (s state) validGrantProfile() bool {
	if !s.pinsGrant() {
		return s.AttachIntent == nil && s.GrantReceipt == nil &&
			(s.CSISource == nil || s.CSISource.ClaimantUID == "")
	}
	return s.Storage == "csi" && s.Kind == "StatefulSet" && s.NativeRequest != nil &&
		s.MountScope.AuditController && s.MountScope.StageKey == guestDiskStage &&
		s.CSISource != nil && s.Source.UID != "" && s.CSISource.ClaimantUID == s.Source.UID && guestMedium(s.CSISource.Binding)
}

// Recovery permits inspection, never an unconditional repeat of attach.
// An operator must resolve older or ambiguous provider protocols.
func (s state) inspectGrant() bool {
	if s.Phase != "AllowingAttach" || !s.pinsGrant() || !s.validGrantProfile() ||
		!s.SourceRetired || s.StorageFenced || s.GrantReceipt != nil || s.AttachIntent == nil ||
		s.CSITarget != nil || s.Candidate.UID != "" || s.CSIDetached == nil {
		return false
	}
	g, err := s.CSIDetached.GrantFor(s.CSISource, s.Source.Node, s.Target, s.StorageCandidate, s.Tx)
	return err == nil && g == *s.AttachIntent && g.SourceUID == s.Source.UID
}

func (s state) checkGrant(n state) error {
	if !n.validGrantProfile() || s.pinsGrant() != n.pinsGrant() {
		return errors.New("changed CSI attachment grant profile")
	}
	if !s.pinsGrant() {
		return nil
	}
	if n.Phase == "AllowingAttach" {
		if s.AttachIntent != nil || !n.inspectGrant() {
			return errors.New("unconfirmed CSI attachment intent")
		}
	} else if !reflect.DeepEqual(s.AttachIntent, n.AttachIntent) {
		return errors.New("changed CSI attachment intent")
	}
	if n.Phase != "ReleasedStorage" {
		if !reflect.DeepEqual(s.GrantReceipt, n.GrantReceipt) {
			return errors.New("changed CSI attachment grant")
		}
		return nil
	}
	r := n.GrantReceipt
	if !s.inspectGrant() || !n.StorageFenced || n.Candidate.UID != "" || r == nil || (r.Result != "created" && r.Result != "existing") ||
		!reflect.DeepEqual(r.Empty, s.CSIDetached) {
		return errors.New("unconfirmed CSI attachment grant")
	}
	return r.Empty.ConfirmGrant(s.CSISource, s.Source.Node, s.Target, s.StorageCandidate, s.Tx, *s.AttachIntent, r.Grant)
}
