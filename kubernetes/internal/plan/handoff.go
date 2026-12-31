package plan

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

// A single dedicated Service can narrow its existing selector to a new UID
// using a transaction-specific label. Require a complete namespace view
// at each boundary. These reads cannot fence concurrent writers.
const (
	Select  = "select"  // both members selected, only the source is Ready
	Held    = "held"    // selector narrowed, destination gate still closed
	Serving = "serving" // sole Ready endpoint on the replacement
	Retired = "retired" // source gone, safe to remove the extra selector
)

var errRouteChange = errors.New("unconfirmed Service configuration, membership or endpoint coverage")

type RouteTarget struct {
	Identity cristatus.Identity
	Node     string
	QoS      string
}

type Handoff struct {
	Source, Destination RouteTarget
	Primary             ServiceRoute
	IP                  string
	SelectorTerms       int
}

// RouteObservation contains no selectors, labels, Pod specs or addresses.
type RouteObservation struct {
	Stage          string   `json:"stage"`
	Service        Identity `json:"service"`
	Configuration  string   `json:"configuration"`
	ReadyUID       string   `json:"readyUID"`
	DestinationUID string   `json:"destinationUID"`
	SelectorTerms  int      `json:"selectorTerms"`
}

type resourceList[T any] struct {
	APIVersion, Kind string
	Metadata         struct {
		ResourceVersion, Continue string
		RemainingItemCount        int
	}
	Items []T
}

func (l resourceList[T]) full(api, kind string) bool {
	return l.APIVersion == api && l.Kind == kind && l.Metadata.ResourceVersion != "" &&
		l.Metadata.Continue == "" && l.Metadata.RemainingItemCount == 0 && l.Items != nil
}

type routeView struct {
	Pods     resourceList[pod]
	Services resourceList[service]
	Slices   resourceList[endpointSlice]
}

func (p *pod) handoffTarget(expected RouteTarget, readyExpected, destination bool, policy string) bool {
	r, m, s := expected.Identity, p.Metadata, p.Status
	if !p.runningContainer(r, expected.QoS) || len(m.OwnerReferences) != 0 || len(m.Finalizers) != 0 ||
		p.Spec.NodeName != expected.Node || p.Spec.RestartPolicy != policy || p.Spec.HostNetwork || p.Spec.HostIPC || p.Spec.HostPID ||
		len(p.Spec.Volumes) != 0 || len(p.Spec.SchedulingGates) != 0 {
		return false
	}
	states := map[string]string{}
	for _, v := range s.Conditions {
		if _, ok := states[v.Type]; ok {
			return false
		}
		states[v.Type] = v.Status
	}
	gate, verified := states[replacement.Verified]
	if destination || r.Handler == "cmotion" {
		if len(p.Spec.ReadinessGates) != 1 || p.Spec.ReadinessGates[0].ConditionType != replacement.Verified ||
			verified != readyExpected || verified && gate != "True" {
			return false
		}
	} else if verified || len(p.Spec.ReadinessGates) != 0 {
		return false
	}
	return states["ContainersReady"] == "True" &&
		(states["Ready"] == "True" && readyExpected || states["Ready"] == "False" && !readyExpected)
}

func (h Handoff) validSource() bool {
	a, r := h.Source.Identity, h.Primary
	return a.Valid() && a.Attempt == 0 && a.SandboxAttempt == 0 && a.Namespace == r.Service.Namespace &&
		h.Source.QoS != "" && h.Source.QoS == h.Destination.QoS && h.Source.Node != "" && h.Destination.Node != "" && h.Source.Node != h.Destination.Node &&
		(a.Handler == "" || a.Handler == "cmotion") &&
		h.SelectorTerms > 0 && r.Service.Kind == "Service" && r.Service.Version != "" && r.Service.UID != "" &&
		!r.Headless && slices.Equal(r.Families, []string{"IPv4"}) && r.ReadyPods == 1 && r.SelectedPods == 1 &&
		r.Slices > 0 && len(r.Blockers) == 0 && r.Membership == Membership(a.UID)
}

func (h Handoff) valid() bool {
	a, b := h.Source.Identity, h.Destination.Identity
	return h.validSource() && b.Valid() && b.Attempt == 0 && b.SandboxAttempt == 0 &&
		a.Namespace == b.Namespace && a.UID != b.UID && a.ID != b.ID && a.Name != b.Name &&
		a.Image == b.Image && a.Container == b.Container && a.IP != b.IP && a.Sandbox != b.Sandbox &&
		b.Handler == "cmotion" && replacement.CandidateName(b.Name)
}

func (h Handoff) readService(v *routeView, stage string) (*service, map[string]string, bool) {
	m := h.Primary.Service
	var s *service
	for i := range v.Services.Items {
		next := &v.Services.Items[i]
		if next.Metadata.Namespace != m.Namespace {
			return nil, nil, false
		}
		if next.Metadata.UID == m.UID || next.Metadata.Name == m.Name {
			if s != nil || next.Metadata.UID != m.UID || next.Metadata.Name != m.Name || next.Metadata.DeletionTimestamp != "" ||
				next.Metadata.ResourceVersion == "" || (next.Metadata.ResourceVersion == m.Version) != (stage == Select) {
				return nil, nil, false
			}
			s = next
		}
	}
	if s == nil || s.Spec.ClusterIP != h.IP || s.Spec.Type != "ClusterIP" || s.Spec.PublishNotReadyAddresses ||
		s.Spec.SessionAffinity != "None" || s.Spec.InternalTrafficPolicy != "Cluster" || s.Spec.TrafficDistribution != "" ||
		!slices.Equal(s.Spec.ClusterIPs, []string{h.IP}) || !slices.Equal(s.Spec.IPFamilies, []string{"IPv4"}) ||
		len(s.Spec.ExternalIPs) > 0 || len(s.Spec.Ports) == 0 {
		return nil, nil, false
	}
	base := s.Spec
	base.Selector = maps.Clone(s.Spec.Selector)
	value, present := base.Selector[replacement.Route]
	if present != (stage != Select) || present && value != h.Destination.Identity.Name {
		return nil, nil, false
	}
	delete(base.Selector, replacement.Route)
	return s, base.Selector, len(base.Selector) == h.SelectorTerms && digestRoutes(base) == h.Primary.Configuration
}

func (h Handoff) readPods(v *routeView, base map[string]string, stage string) (*pod, *pod, bool) {
	a, b := h.Source.Identity, h.Destination.Identity
	step := membershipAt(stage)
	var src, dst *pod
	match := &selector{MatchLabels: base}
	for i := range v.Pods.Items {
		p := &v.Pods.Items[i]
		m := p.Metadata
		if m.Namespace != a.Namespace {
			return nil, nil, false
		}
		val, routed := m.Labels[replacement.Route]
		switch m.UID {
		case a.UID:
			if src != nil || !step.source || routed || !matches(match, m.Labels) || !p.handoffTarget(h.Source, true, false, step.policy) {
				return nil, nil, false
			}
			src = p
		case b.UID:
			if dst != nil || val != b.Name || !matches(match, m.Labels) {
				return nil, nil, false
			}
			if step.waiting {
				if !h.waitingTarget(p) {
					return nil, nil, false
				}
			} else if !p.handoffTarget(h.Destination, step.ready, true, step.policy) {
				return nil, nil, false
			}
			dst = p
		default:
			if m.Name == a.Name || m.Name == b.Name || val == b.Name || matches(match, m.Labels) ||
				p.Status.PodIP == a.IP || p.Status.PodIP == b.IP {
				return nil, nil, false
			}
			for _, ip := range p.Status.PodIPs {
				if ip.IP == a.IP || ip.IP == b.IP {
					return nil, nil, false
				}
			}
		}
	}
	if dst == nil || (src != nil) != step.source {
		return nil, nil, false
	}
	original := maps.Clone(dst.Metadata.Labels)
	delete(original, replacement.Route)
	if src != nil && !maps.Equal(src.Metadata.Labels, original) {
		return nil, nil, false
	}
	for _, s := range v.Services.Items {
		if s.Metadata.UID == h.Primary.Service.UID || len(s.Spec.Selector) == 0 {
			continue
		}
		sub := &selector{MatchLabels: s.Spec.Selector}
		if matches(sub, original) || matches(sub, dst.Metadata.Labels) {
			return nil, nil, false
		}
	}
	return src, dst, true
}

func (h Handoff) checkEndpoints(v *routeView, s *service, src, dst *pod, stage string) bool {
	a, b := h.Source.Identity, h.Destination.Identity
	step := membershipAt(stage)
	old, next, owned := 0, 0, 0
	for i := range v.Slices.Items {
		es := &v.Slices.Items[i]
		if es.Metadata.Namespace != a.Namespace {
			return false
		}
		ours := es.Metadata.Labels[serviceLabel] == s.Metadata.Name
		if ours && (!es.ownedBy(s) || es.AddressType != "IPv4") {
			return false
		}
		if ours {
			owned++
		}
		for _, e := range es.Endpoints {
			uid := e.TargetRef.UID
			if !ours {
				if uid == a.UID || uid == b.UID || slices.Contains(e.Addresses, a.IP) || slices.Contains(e.Addresses, b.IP) {
					return false
				}
				continue
			}
			if len(e.Addresses) != 1 {
				return false
			}
			switch uid {
			case a.UID:
				if !step.originalEndpoint || e.Addresses[0] != a.IP || !e.agrees(src, s, es) {
					return false
				}
				old++
			case b.UID:
				if e.Addresses[0] != b.IP || !e.matchesPod(dst, s, es, step.ready) {
					return false
				}
				next++
			default:
				return false
			}
		}
	}
	if step.policy == "Always" && owned != h.Primary.Slices {
		return false
	}
	if step.originalEndpoint && old != 1 || !step.originalEndpoint && old != 0 {
		return false
	}
	if step.waiting && dst.Status.PodIP == "" {
		return next == 0
	}
	return next == 1
}

// Inspect an unpaginated snapshot. A positive result describes only the
// observed namespace. The caller must use both UID and version preconditions.
func (h Handoff) Inspect(stage string, raw json.RawMessage) (RouteObservation, error) {
	var v routeView
	if !slices.Contains([]string{Select, Held, Serving, Retired}, stage) || !h.valid() || json.Unmarshal(raw, &v) != nil ||
		!v.Pods.full("v1", "PodList") || !v.Services.full("v1", "ServiceList") ||
		!v.Slices.full("discovery.k8s.io/v1", "EndpointSliceList") {
		return RouteObservation{}, errRouteChange
	}
	svc, base, ok := h.readService(&v, stage)
	if !ok {
		return RouteObservation{}, errRouteChange
	}
	src, dst, ok := h.readPods(&v, base, stage)
	if !ok || !h.checkEndpoints(&v, svc, src, dst, stage) {
		return RouteObservation{}, errRouteChange
	}
	ready := ""
	if stage == Select {
		ready = h.Source.Identity.UID
	} else if stage != Held {
		ready = h.Destination.Identity.UID
	}
	return RouteObservation{Stage: stage, Service: ref("Service", svc.Metadata), Configuration: digestRoutes(svc.Spec),
		ReadyUID: ready, DestinationUID: h.Destination.Identity.UID, SelectorTerms: len(base)}, nil
}
