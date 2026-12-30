package main

import (
	"crypto/sha1"
	"fmt"
	"reflect"
)

// This handshake requires the independent writer, dedicated Services
// and a retired source. For a mounted StatefulSet the first release
// additionally needs an observed on-disk transaction before streaming.
func (s state) relayProfile() bool {
	return s.SupervisedRelay && txID.MatchString(s.Tx) && s.Origin != (origin{}) &&
		(s.Kind == "Deployment" || s.Kind == "StatefulSet") &&
		s.OriginalPolicy == nil && s.validOrigin() && s.Source.Container == "redis" &&
		(s.Storage == "none" || s.Storage == "nfs" && s.Origin.Single != (importedController{})) && !s.DirectTCP && s.Group == nil && !s.ServiceIsolation &&
		s.DirectCRI && s.SourceRoutes != nil
}

func (s state) noRelayEvidence() bool {
	return s.FirstWrite == nil && s.ResumeRoutes == nil && s.Held.ReleaseTx == "" && s.Held.ReleaseHoldUS == 0 &&
		s.Resumed.ReleaseTx == "" && s.Resumed.ReleaseHoldUS == 0
}

func (s state) initialRelay() bool {
	return s.noRelayEvidence() && (!s.SupervisedRelay || s.relayProfile() &&
		s.Held == (progress{}) && s.Resumed == (progress{}))
}

// Match the synthetic application's rolling data checksum. A correct
// acknowledgement is exactly one step from the held writer.
func (s state) releasedOnce() bool {
	h, r := s.Held, s.Resumed
	sum := sha1.Sum([]byte(fmt.Sprintf("%s:%d", h.Chain, h.Count+1)))
	return h.ReleaseTx == s.Tx && h.ReleaseHoldUS == 0 && r.ReleaseTx == s.Tx &&
		r.ReleaseHoldUS > 0 && r.Count == h.Count+1 && r.Chain == fmt.Sprintf("%x", sum)
}

func (s state) resumeMembership() bool {
	start, before := s.binding(s.SourceRoutes, s.Source.UID)
	end, after := s.binding(s.ResumeRoutes, s.Destination.UID)
	return before && after && start != nil && reflect.DeepEqual(start, end)
}

// Recovery can authorize inspection only. A missing writer or an
// ambiguous response must never produce a second release command.
func (s state) inspectPublication() bool {
	c, d := s.Candidate, s.Destination
	if !s.relayProfile() || !s.VerificationGated || !s.SourceRetired ||
		!s.publicationOwner() || !s.validFirstWrite() || !s.sealedConfig() ||
		!reflect.DeepEqual(s.PublishingConfig, s.OriginalConfig) || !reflect.DeepEqual(s.VerifiedConfig, s.OriginalConfig) ||
		!s.taskCRI(d, s.DestinationRuntime, true) || c.UID != d.UID || c.ID != d.ID || c.Name != d.Name ||
		d.UID == s.Source.UID || d.ID == s.Source.ID || d.Node != s.Target || d.Node == s.Source.Node ||
		d.Container != s.Source.Container || d.Image != s.Source.Image || d.QoS != s.Source.QoS ||
		s.Before != s.After || !s.residentMatches(s.Before) || s.Held.ReleaseTx != s.Tx ||
		s.Held.ReleaseHoldUS != 0 || s.Held.Count < 1 || !token.MatchString(s.Held.Chain) ||
		s.Before.Count != s.Held.Count || s.Before.Chain != s.Held.Chain {
		return false
	}
	if s.Phase == "Activated" {
		return s.RouteVerified && s.resumeMembership() && s.releasedOnce()
	}
	if s.RouteVerified || s.SiblingAfter != nil || s.Resumed != (progress{}) {
		return false
	}
	return s.Phase == "Publishing" && s.ResumeRoutes == nil ||
		s.Phase == "Resuming" && s.resumeMembership()
}

func (s state) checkRelay(n state) bool {
	if s.SupervisedRelay != n.SupervisedRelay {
		return false
	}
	if !s.SupervisedRelay {
		return n.noRelayEvidence()
	}
	if !n.relayProfile() || !n.validFirstWrite() ||
		n.Phase != "Activated" && !reflect.DeepEqual(s.FirstWrite, n.FirstWrite) {
		return false
	}
	if n.Phase == "Holding" {
		if n.Held.ReleaseTx != s.Tx || n.Held.ReleaseHoldUS != 0 {
			return false
		}
	} else if n.Held != s.Held {
		return false
	}
	if n.Phase != "Resuming" && !reflect.DeepEqual(s.ResumeRoutes, n.ResumeRoutes) {
		return false
	}
	if n.Phase != "Activated" && n.Phase != "RolledBack" && n.Resumed != s.Resumed {
		return false
	}
	switch n.Phase {
	case "Publishing", "Resuming", "Activated":
		return n.inspectPublication()
	case "RolledBack":
		return n.releasedOnce() && n.ResumeRoutes == nil
	case "Committed":
		return s.inspectPublication() && n.Destination == s.Destination && s.Before == n.Before && s.After == n.After
	}
	return true
}
