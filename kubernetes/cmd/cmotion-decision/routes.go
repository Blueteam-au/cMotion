package main

import (
	"errors"
	"reflect"
	"slices"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// The isolated fixture has one dedicated Service per writer. A two-member
// workload also has a shared pool, and StatefulSets have a headless Service.
// Persist their identities independently of transient slice IDs and versions.
type routeIdentity struct{ UID, Configuration string }
type routing struct {
	Dedicated, Pool, Headless routeIdentity
	PeerUID                   string
}

func routes(row *plan.RoutePlan, app, kind, uid, primary, pool, peer string) (*routing, bool) {
	if row == nil {
		return nil, true
	}
	if row.AdditionalServices != 0 || uid == "" || primary == "" || peer == uid || (pool == "") != (peer == "") {
		return nil, false
	}
	base := strings.TrimSuffix(app, "-peer")
	members := []string{uid}
	if peer != "" {
		members = append(members, peer)
	}
	snapshot := &routing{PeerUID: peer}
	seen := map[string]bool{}
	for _, r := range row.Services {
		s := r.Service
		if s.Kind != "Service" || s.Namespace != "motion-runtime" || s.UID == "" || s.Version == "" || seen[s.UID] ||
			r.Slices < 1 || len(r.Blockers) != 0 || !slices.Equal(r.Families, []string{"IPv4"}) ||
			!txID.MatchString(r.Configuration) || r.ReadyPods != r.SelectedPods {
			return nil, false
		}
		seen[s.UID] = true
		want := members
		var slot *routeIdentity
		switch {
		case s.Name == app && !r.Headless && s.UID == primary:
			want, slot = members[:1], &snapshot.Dedicated
		case s.Name == base+"-pool" && !r.Headless && s.UID == pool:
			slot = &snapshot.Pool
		case kind == "StatefulSet" && s.Name == base+"-headless" && r.Headless:
			slot = &snapshot.Headless
		default:
			return nil, false
		}
		if slot.UID != "" || r.SelectedPods != len(want) || r.Membership != plan.Membership(want...) {
			return nil, false
		}
		*slot = routeIdentity{s.UID, r.Configuration}
	}
	return snapshot, snapshot.Dedicated.UID == primary && snapshot.Pool.UID == pool && (snapshot.Headless.UID != "") == (kind == "StatefulSet")
}

func (s state) binding(row *plan.RoutePlan, uid string) (*routing, bool) {
	peer := ""
	if s.Sibling != nil {
		peer = s.Sibling.Identity.Task.UID
	}
	return routes(row, s.Origin.routeName(s.App), s.Kind, uid, s.Service.UID, s.pool().UID, peer)
}

func (s state) sourceBinding() *routing {
	r, _ := s.binding(s.SourceRoutes, s.Source.UID)
	return r
}

func (s state) checkRoutes(n state) bool {
	if !reflect.DeepEqual(s.SourceRoutes, n.SourceRoutes) {
		return false
	}
	if n.Phase != "Committed" && n.Phase != "RolledBack" {
		return n.FinalRoutes == nil
	}
	uid := n.Source.UID
	if n.Phase == "Committed" {
		uid = n.Destination.UID
	}
	start, ok := s.binding(s.SourceRoutes, s.Source.UID)
	end, done := n.binding(n.FinalRoutes, uid)
	return ok && done && reflect.DeepEqual(start, end)
}

// A recorded peer can have moved since this owner's last transaction.
// Substitute only the current ledger UID of the same controller and pool.
func (l *ledger) currentRoutes(app string, o owner) *routing {
	if o.Routes == nil {
		return nil
	}
	r := *o.Routes
	if r.PeerUID != "" {
		for name, other := range l.Owners {
			if name != app && other.SubjectUID == o.SubjectUID && other.Pool == o.Pool {
				r.PeerUID = other.Task.UID
			}
		}
	}
	return &r
}

func (e evacuation) auditRoutes(l *ledger, r plan.Report) error {
	bad := errors.New("missing or conflicting Service and EndpointSlice observations")
	view := r.Evacuation.Routes
	if (view != nil) != r.RoutesAudited {
		return bad
	}
	for _, o := range l.Owners {
		if (o.Routes != nil) != r.RoutesAudited {
			return bad
		}
	}
	if view == nil {
		for _, p := range r.Pods {
			if p.Routes != nil {
				return bad
			}
		}
		return nil
	}
	if view.Unmatched != 0 || view.InvalidNetwork || view.RetainedObservations != 0 ||
		view.NoSourceReferences != (view.SourceObservations == 0) || view.NoSourceReferences != (len(r.Evacuation.Remaining) == 0) {
		return bad
	}
	minimum := 0
	for _, m := range e.Queue[e.Completed:] {
		o := l.Owners[m.App]
		prev := l.currentRoutes(m.App, o)
		if prev == nil {
			return bad
		}
		index := slices.IndexFunc(r.Pods, func(p plan.PodPlan) bool { return p.UID == m.SourceUID })
		if index < 0 {
			return bad
		}
		p := r.Pods[index]
		active, ok := routes(p.Routes, o.Origin.routeName(m.App), o.Kind, p.UID, o.Service.UID, o.Pool.UID, prev.PeerUID)
		if !ok || active == nil || *active != *prev || len(p.Services) != len(p.Routes.Services) {
			return bad
		}
		for _, route := range p.Routes.Services {
			if !slices.Contains(p.Services, route.Service) {
				return bad
			}
			minimum++
		}
	}
	if view.SourceObservations < minimum {
		return bad
	}
	return nil
}
