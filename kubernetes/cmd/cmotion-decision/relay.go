package main

import (
	"crypto/sha1"
	"fmt"
	"reflect"
)

// The guarded HTTP Pod keeps its source frozen, with an exclusive
// worker grant. Controllers must already have retired their source.
func (s state) switchRelay() bool {
	return s.SupervisedRelay && s.Kind == "Pod" && s.GuardedRestore && s.LiveService != nil
}

func (s state) relayProfile() bool {
	if !s.SupervisedRelay || !txID.MatchString(s.Tx) || s.Origin == (origin{}) || !s.validOrigin() ||
		s.OriginalPolicy != nil || s.DirectTCP || s.Group != nil || s.ServiceIsolation || !s.DirectCRI || s.SourceRoutes == nil {
		return false
	}
	if s.switchRelay() {
		return s.Storage == "none" && s.Sibling == nil && s.Origin.HTTP != (httpWitness{}) &&
			s.Origin.Template != (templateBinding{}) && s.validGuard()
	}
	return (s.Kind == "Deployment" || s.Kind == "StatefulSet") && s.Source.Container == "redis" &&
		(s.Storage == "none" || s.Storage == "nfs" && s.Origin.Single != (importedController{}))
}

func (s state) noRelayEvidence() bool {
	return s.HTTPStream == nil && s.FirstWrite == nil && s.ResumeRoutes == nil && s.Held.ReleaseTx == "" && s.Held.ReleaseHoldUS == 0 &&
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
	if !before || !after || start == nil || end == nil {
		return false
	}
	if s.switchRelay() {
		// The selector is still narrowed to the exact destination. Its
		// original configuration can return only after source retirement.
		p := s.LiveService.Serving
		if p == nil || len(s.ResumeRoutes.Services) != 1 || s.ResumeRoutes.Services[0].Service != p.Service {
			return false
		}
		start.Dedicated.Configuration = p.Configuration
	}
	return *start == *end
}

// Recovery can authorize inspection only. A missing writer or an
// ambiguous response must never produce a second release command.
func (s state) inspectPublication() bool {
	c, d := s.Candidate, s.Destination
	if !s.relayProfile() || s.HTTPStream != nil || !s.VerificationGated || s.SourceRetired == s.switchRelay() ||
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
	return (s.Phase == "Publishing" || s.Phase == "Switching" && s.switchRelay()) && s.ResumeRoutes == nil ||
		s.Phase == "Resuming" && s.resumeMembership()
}

func (s state) checkRelay(n state) bool {
	if s.SupervisedRelay != n.SupervisedRelay {
		return false
	}
	if !s.SupervisedRelay {
		return n.noRelayEvidence()
	}
	if !n.relayProfile() || !n.validFirstWrite() || !n.confirmStream() ||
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
	case "Publishing", "Switching", "Resuming", "Activated":
		return n.inspectPublication()
	case "RolledBack":
		return n.releasedOnce() && n.ResumeRoutes == nil
	case "Committed":
		return s.inspectPublication() && n.Destination == s.Destination && s.Before == n.Before && s.After == n.After
	}
	return true
}

// After the first response the relay deliberately waits for independent
// verification. Also prove a later write through the reopened stream.
func (s state) confirmStream() bool {
	if !s.switchRelay() || s.Phase != "Committed" {
		return s.HTTPStream == nil
	}
	r, next := s.Resumed, s.HTTPStream
	if next == nil || !s.releasedOnce() || next.ReleaseTx != "" || next.ReleaseHoldUS != 0 ||
		r.Count < 1 || next.Count <= r.Count || next.Count-r.Count > 65536 || !token.MatchString(next.Chain) {
		return false
	}
	chain := r.Chain
	for count := r.Count; count < next.Count; count++ {
		chain = fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("%s:%d", chain, count+1))))
	}
	return chain == next.Chain
}
