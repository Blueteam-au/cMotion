package csifence

import (
	"errors"
	"math"
)

// AttachGrant identifies one possible writer in a detached generation.
// Providers must install it with create-if-absent semantics scoped to the
// medium and generation. Nothing in this record establishes attachment.
type AttachGrant struct {
	Transaction   string `json:"transaction"`
	Generation    uint64 `json:"generation"`
	Key           string `json:"key"`
	Node          string `json:"node"`
	Registration  string `json:"registration"`
	CandidateUID  string `json:"candidateUID"`
	SourceUID     string `json:"sourceUID"`
	AttachmentUID string `json:"attachmentUID"`
	ClaimUID      string `json:"claimUID"`
	VolumeUID     string `json:"volumeUID"`
	DriverUID     string `json:"driverUID"`
}

// GrantFor derives the exact conditional grant from the source publication
// and a complete empty observation. It never treats a missing observation
// or a previous grant as evidence that the medium is still free.
func (o *Observation) GrantFor(old *Observation, from, to, pod, tx string) (AttachGrant, error) {
	if err := o.Detached(old, from, to, pod); err != nil {
		return AttachGrant{}, err
	}
	if !keyPattern.MatchString(tx) || o.Provider.Generation == math.MaxUint64 {
		return AttachGrant{}, errors.New("invalid transaction or exhausted CSI provider generation")
	}
	return AttachGrant{
		Transaction: tx, Generation: o.Provider.Generation, Key: o.Binding.VolumeKey, Node: to,
		Registration: o.Registrations[to], CandidateUID: pod, SourceUID: old.Consumers[0].PodUID,
		AttachmentUID: old.Attachments[0].UID, ClaimUID: o.Binding.ClaimUID, VolumeUID: o.Binding.VolumeUID, DriverUID: o.Binding.DriverUID,
	}, nil
}

// ConfirmGrant requires a fresh empty observation and an affirmative
// provider readback. On conflict, keep the new Pod gated for inspection.
func (o *Observation) ConfirmGrant(old *Observation, from, to, pod, tx string, intent, readback AttachGrant) error {
	expected, err := o.GrantFor(old, from, to, pod, tx)
	if err != nil {
		return err
	}
	if expected != intent || intent != readback {
		return errors.New("missing or conflicting CSI writer grant")
	}
	return nil
}
