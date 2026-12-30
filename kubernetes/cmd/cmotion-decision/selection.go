package main

import (
	"maps"
	"reflect"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

// A standalone Pod with a single dedicated Service can use ordinary
// kubelet readiness while its staging labels exclude all Service traffic.
// The trusted observer supplies complete namespace-wide inventories.
type selection struct {
	Service                          service
	Selector, Labels                 map[string]string
	Selected, Endpoints, Subscribers []string
	CandidateUID, EndpointIP         string
	CandidateReady                   bool
}

const routeLabel = "cmotion.blueteam.au/route"

type runtimeRelease struct{ UID, ID, Tx, Digest string }

func (s state) initialSelection() bool {
	return s.Release == nil && (!s.RuntimeFirst || s.ServiceIsolation) &&
		s.ReservedRoute == nil && s.RestoreRoute == nil && s.VerifiedRoute == nil && s.PublishingRoute == nil &&
		s.ActiveRoute == nil && s.FinalRoute == nil && (!s.ServiceIsolation ||
		s.Kind == "Pod" && s.Storage == "none" && s.Source.IP != "" && s.Source.QoS == "Burstable" &&
			s.Group == nil && !s.DirectTCP && s.SourceRuntime.Tree == (tasktree.Receipt{}) &&
			s.OriginalPolicy == nil && s.OriginalConfig == nil)
}

func (s state) selectionMatches(o *selection, phase string) bool {
	if !s.ServiceIsolation {
		return o == nil
	}
	c := s.Candidate
	if o == nil || o.Service != s.Service || o.Subscribers == nil || len(s.Tx) < 12 || c.Name != "copy-"+s.Tx[:12] ||
		c.UID == "" || c.UID == s.Source.UID || c.Name == s.App || o.CandidateUID != c.UID {
		return false
	}
	app := map[string]string{"app": s.App}
	selector, labels := app, map[string]string{"app": c.Name, routeLabel: c.Name}
	uid, ip := s.Source.UID, s.Source.IP
	ready := phase != "Reserved" && phase != "Restoring"
	target := phase == "Activated" || phase == "Committed"
	if target {
		uid, ip = c.UID, s.Destination.IP
		labels = app
		if phase == "Activated" {
			selector = map[string]string{routeLabel: c.Name}
			labels = map[string]string{"app": s.App, routeLabel: c.Name}
		}
	}
	if ready && (s.Destination.UID != c.UID || s.Destination.IP == "" || s.Destination.IP == s.Source.IP) {
		return false
	}
	return o.CandidateReady == ready && maps.Equal(o.Selector, selector) && maps.Equal(o.Labels, labels) &&
		slices.Equal(o.Selected, []string{uid}) && slices.Equal(o.Endpoints, []string{uid}) && o.EndpointIP == ip &&
		(!target && len(o.Subscribers) == 0 || target && slices.Equal(o.Subscribers, []string{s.Service.UID}))
}

func (s state) isolatedBeforeRestore() bool {
	return s.Release == nil && (!s.RuntimeFirst || s.ServiceIsolation) &&
		s.selectionMatches(s.ReservedRoute, "Reserved") && s.selectionMatches(s.RestoreRoute, "Restoring")
}

func (s state) checkRelease(n state) bool {
	if s.RuntimeFirst != n.RuntimeFirst {
		return false
	}
	if !s.RuntimeFirst || n.Phase != "Commit" {
		return reflect.DeepEqual(s.Release, n.Release)
	}
	return s.ServiceIsolation && s.Release == nil && n.Release != nil && len(s.Rounds) == 3 &&
		*n.Release == (runtimeRelease{s.Candidate.UID, s.Candidate.ID, s.Tx, s.Rounds[2].Digest})
}

func (s state) checkSelection(n state) bool {
	step := func(phase string, prior, next *selection) bool {
		if n.Phase == phase {
			return prior == nil && n.selectionMatches(next, phase)
		}
		return reflect.DeepEqual(prior, next)
	}
	return n.ServiceIsolation == s.ServiceIsolation && s.checkRelease(n) &&
		step("Reserved", s.ReservedRoute, n.ReservedRoute) &&
		step("Restoring", s.RestoreRoute, n.RestoreRoute) &&
		step("Commit", s.VerifiedRoute, n.VerifiedRoute) &&
		step("Publishing", s.PublishingRoute, n.PublishingRoute) &&
		step("Activated", s.ActiveRoute, n.ActiveRoute) &&
		step("Committed", s.FinalRoute, n.FinalRoute)
}
