package main

import (
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

// The validation writer pauses after the queued write. The second
// observation is independent of its acknowledgement. A prefix digest
// covers the old manifest, base file and original length of the increment.
type firstWrite struct {
	Witness                    witness
	Share                      *csifence.Share
	PrefixSHA256, SuffixSHA256 string
}

func (s state) validFirstWrite() bool {
	ack := s.FirstWrite
	if !s.SupervisedRelay || s.Storage != "nfs" || s.Phase != "Activated" && s.Phase != "Committed" {
		return ack == nil
	}
	old := s.Before
	if ack == nil || !s.releasedOnce() || !s.SourceRetired || !s.StorageFenced || s.ShareTarget == nil ||
		!reflect.DeepEqual(ack.Share, s.ShareTarget) || old != s.After || old.Offset <= 0 || old.FD < 3 ||
		!txID.MatchString(old.StorageSHA256) || old.StorageSHA256 != ack.PrefixSHA256 ||
		!txID.MatchString(ack.Witness.StorageSHA256) || old.StorageSHA256 == ack.Witness.StorageSHA256 ||
		old.Count != s.Held.Count || old.Chain != s.Held.Chain || ack.Witness.Offset <= old.Offset {
		return false
	}
	before := localproof.AOFEnd{Count: old.Count, Chain: old.Chain}
	after := localproof.AOFEnd{Count: s.Resumed.Count, Chain: s.Resumed.Chain}
	if !before.MatchesNext(after, ack.Witness.Offset-old.Offset, ack.SuffixSHA256) {
		return false
	}
	old.Count, old.Chain = after.Count, after.Chain
	old.Offset, old.StorageSHA256 = ack.Witness.Offset, ack.Witness.StorageSHA256
	return old == ack.Witness
}

func (s state) publicationOwner() bool {
	if s.Sibling != nil {
		return !s.StorageFenced && s.SiblingGated != nil &&
			s.SiblingGated.Identity == s.Sibling.Identity && s.SiblingGated.Count > s.Sibling.Count &&
			(s.Phase != "Activated" || s.SiblingAfter != nil &&
				s.SiblingAfter.Identity == s.Sibling.Identity && s.SiblingAfter.Count > s.SiblingGated.Count)
	}
	if s.Origin.Single == (importedController{}) || s.SiblingAfter != nil || s.SiblingGated != nil {
		return false
	}
	if s.Storage == "none" {
		return !s.StorageFenced
	}
	// Reconcile all four records even when recovering only to inspect.
	// New samples are still required on the Resuming and Activated edges.
	return s.Storage == "nfs" && s.StorageFenced && s.StorageCandidate == s.Destination.UID &&
		s.ShareTarget.Republished(s.ShareSource, s.ShareStopped, s.ShareGranted,
			s.Source.Node, s.Target, s.StorageCandidate) == nil
}
