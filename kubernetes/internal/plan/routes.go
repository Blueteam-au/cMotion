package plan

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
)

// EndpointSlices are a separate read from Services and Pods. This audit
// describes agreement at inspection time. It cannot fence a live client.
const (
	serviceLabel = "kubernetes.io/service-name"
	managerLabel = "endpointslice.kubernetes.io/managed-by"
	sliceManager = "endpointslice-controller.k8s.io"
)

type servicePort struct {
	Name, Protocol, AppProtocol string
	Port                        int
	TargetPort                  any
}

type endpointPort struct {
	Name, Protocol, AppProtocol string
	Port                        int
}

type endpoint struct {
	Addresses  []string
	NodeName   string
	TargetRef  struct{ Kind, APIVersion, Namespace, Name, UID string }
	Conditions struct{ Ready, Serving, Terminating *bool }
	Hints      any
}

type endpointSlice struct {
	Metadata    meta
	AddressType string
	Ports       []endpointPort
	Endpoints   []endpoint
}

type RoutePlan struct {
	Services           []ServiceRoute `json:"services"`
	AdditionalServices int            `json:"additionalServices"`
}

type ServiceRoute struct {
	Membership    string   `json:"membership"`
	Configuration string   `json:"configuration"`
	Service       Identity `json:"service"`
	Headless      bool     `json:"headless"`
	Families      []string `json:"families"`
	Slices        int      `json:"slices"`
	SelectedPods  int      `json:"selectedPods"`
	ReadyPods     int      `json:"readyPods"`
	Blockers      []string `json:"blockers,omitempty"`
}

// Membership identifies the sorted selection without repeating all peer
// UIDs in every Pod report. It is not an authenticated routing proof.
func Membership(uids ...string) string {
	ids := slices.Clone(uids)
	slices.Sort(ids)
	return digestRoutes(ids)
}

func digestRoutes(v any) string {
	b, _ := json.Marshal(v) // only JSON projections from the inventory
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func (r *ServiceRoute) block(reason string) {
	if !slices.Contains(r.Blockers, reason) {
		r.Blockers = append(r.Blockers, reason)
	}
}

type serviceKey struct{ namespace, name string }
type routeIndex struct {
	services map[serviceKey]*service
	pods     map[string][]*pod
	slices   map[serviceKey][]*endpointSlice
	byUID    map[string][]serviceKey
	byIP     map[netip.Addr][]serviceKey
	cache    map[serviceKey]ServiceRoute
}

func address(ip string) netip.Addr {
	a, err := netip.ParseAddr(ip)
	if err != nil || a.Zone() != "" || a.IsUnspecified() || a.IsMulticast() || a.IsLoopback() {
		return netip.Addr{}
	}
	return a.Unmap()
}

func family(a netip.Addr) string {
	switch {
	case a.Is4():
		return "IPv4"
	case a.Is6():
		return "IPv6"
	}
	return ""
}

func indexRoutes(pods []pod, services []service, entries []endpointSlice) *routeIndex {
	idx := &routeIndex{services: map[serviceKey]*service{}, pods: map[string][]*pod{},
		slices: map[serviceKey][]*endpointSlice{}, byUID: map[string][]serviceKey{},
		byIP: map[netip.Addr][]serviceKey{}, cache: map[serviceKey]ServiceRoute{}}
	for j := range pods {
		p := &pods[j]
		idx.pods[p.Metadata.Namespace] = append(idx.pods[p.Metadata.Namespace], p)
	}
	for j := range services {
		s := &services[j]
		idx.services[serviceKey{s.Metadata.Namespace, s.Metadata.Name}] = s
	}
	for j := range entries {
		s := &entries[j]
		key := serviceKey{s.Metadata.Namespace, s.Metadata.Labels[serviceLabel]}
		idx.slices[key] = append(idx.slices[key], s)
		for _, e := range s.Endpoints {
			if uid := e.TargetRef.UID; uid != "" {
				idx.byUID[uid] = append(idx.byUID[uid], key)
			}
			for _, raw := range e.Addresses {
				if ip := address(raw); ip.IsValid() {
					idx.byIP[ip] = append(idx.byIP[ip], key)
				}
			}
		}
	}
	return idx
}

// A named target can resolve to a different port on each selected Pod.
// Consider regular containers and restartable init containers only.
func target(p *pod, port servicePort) int {
	switch v := port.TargetPort.(type) {
	case nil:
		return port.Port
	case float64: // JSON numeric targetPort
		if v == float64(int(v)) && v >= 1 && v <= 65535 {
			return int(v)
		}
	case string:
		if v == "" {
			return 0
		}
		found := 0
		for n, group := range [][]container{p.Spec.Containers, p.Spec.InitContainers} {
			for _, c := range group {
				if n == 1 && c.RestartPolicy != "Always" {
					continue
				}
				for _, binding := range c.Ports {
					if binding.Name == v && binding.Protocol == port.Protocol {
						if found != 0 {
							return 0
						}
						found = binding.ContainerPort
					}
				}
			}
		}
		return found
	}
	return 0
}

func portsAgree(p *pod, s *service, ports []endpointPort) bool {
	if len(ports) != len(s.Spec.Ports) || len(ports) == 0 && s.Spec.ClusterIP != "None" {
		return false
	}
	want := make(map[endpointPort]bool, len(ports))
	for _, port := range s.Spec.Ports {
		n := target(p, port)
		if port.Protocol != "TCP" || port.Port < 1 || port.Port > 65535 || n < 1 || n > 65535 {
			return false
		}
		want[endpointPort{port.Name, port.Protocol, port.AppProtocol, n}] = true
	}
	for _, ep := range ports {
		if !want[ep] {
			return false
		}
		delete(want, ep)
	}
	return len(want) == 0
}

func podAddresses(p *pod) map[string]netip.Addr {
	first := address(p.Status.PodIP)
	if !first.IsValid() {
		return nil
	}
	addresses := map[string]netip.Addr{family(first): first}
	for n, ip := range p.Status.PodIPs {
		a := address(ip.IP)
		if !a.IsValid() || n == 0 && a != first || n > 0 && addresses[family(a)].IsValid() {
			return nil
		}
		addresses[family(a)] = a
	}
	return addresses
}

func (e endpoint) agrees(p *pod, s *service, es *endpointSlice) bool {
	return e.matchesPod(p, s, es, true)
}

func (e endpoint) matchesPod(p *pod, s *service, es *endpointSlice, ready bool) bool {
	ref, flags := e.TargetRef, e.Conditions
	return ref.Kind == "Pod" && (ref.APIVersion == "" || ref.APIVersion == "v1") &&
		ref.Namespace == p.Metadata.Namespace && ref.Name == p.Metadata.Name && ref.UID == p.Metadata.UID &&
		e.NodeName == p.Spec.NodeName && e.NodeName != "" && e.Hints == nil &&
		flags.Ready != nil && *flags.Ready == ready && flags.Serving != nil && *flags.Serving == ready &&
		flags.Terminating != nil && !*flags.Terminating && portsAgree(p, s, es.Ports)
}

func (s *endpointSlice) ownedBy(svc *service) bool {
	m := s.Metadata
	if m.UID == "" || m.DeletionTimestamp != "" || m.Labels[managerLabel] != sliceManager || len(m.OwnerReferences) != 1 {
		return false
	}
	o := m.OwnerReferences[0]
	return o.Controller && o.Kind == "Service" && o.APIVersion == "v1" && o.Name == svc.Metadata.Name && o.UID == svc.Metadata.UID
}

func (idx *routeIndex) service(key serviceKey) ServiceRoute {
	if existing, ok := idx.cache[key]; ok {
		return existing
	}
	s := idx.services[key]
	v := s.Spec
	r := ServiceRoute{Service: ref("Service", s.Metadata), Headless: v.ClusterIP == "None",
		Families: v.IPFamilies, Slices: len(idx.slices[key])}
	if s.Metadata.UID == "" || s.Metadata.DeletionTimestamp != "" || v.Type != "ClusterIP" || v.PublishNotReadyAddresses ||
		v.InternalTrafficPolicy != "" && v.InternalTrafficPolicy != "Cluster" || v.SessionAffinity != "" && v.SessionAffinity != "None" ||
		v.TrafficDistribution != "" || len(v.ExternalIPs) > 0 {
		r.block("Service identity or traffic policy needs a separate handoff")
	}
	if len(v.IPFamilies) == 0 || len(v.IPFamilies) > 2 || len(v.IPFamilies) == 2 && v.IPFamilies[0] == v.IPFamilies[1] {
		r.block("invalid Service address families")
	}
	if !r.Headless && (len(v.ClusterIPs) != len(v.IPFamilies) || len(v.ClusterIPs) == 0 || v.ClusterIPs[0] != v.ClusterIP) {
		r.block("inconsistent Service addresses")
	}
	for n, f := range v.IPFamilies {
		if f != "IPv4" && f != "IPv6" || !r.Headless && (n >= len(v.ClusterIPs) || family(address(v.ClusterIPs[n])) != f) {
			r.block("inconsistent Service address family")
		}
	}
	members := map[string]*pod{}
	type destination struct{ uid, family string }
	expected := map[destination]netip.Addr{}
	addresses := map[netip.Addr]bool{}
	for _, p := range idx.pods[key.namespace] {
		if !matches(&selector{MatchLabels: v.Selector}, p.Metadata.Labels) || p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" {
			continue
		}
		uid := p.Metadata.UID
		r.SelectedPods++
		if uid == "" || members[uid] != nil || p.Metadata.DeletionTimestamp != "" || p.Status.Phase != "Running" ||
			p.Spec.HostNetwork || !ready(p.Status.Conditions) {
			r.block("selected Pod is unsettled or has ambiguous identity")
			continue
		}
		members[uid] = p
		ips := podAddresses(p)
		for _, f := range v.IPFamilies {
			a := ips[f]
			if !a.IsValid() || addresses[a] {
				r.block("missing or ambiguous Pod address")
				continue
			}
			addresses[a] = true
			expected[destination{uid, f}] = a
		}
	}
	// A controller may publish an endpoint in two slices during a rebalance.
	// Count an exact repeat once and flag any conflicting observation.
	found := map[destination]bool{}
	for _, es := range idx.slices[key] {
		if !es.ownedBy(s) || !slices.Contains(v.IPFamilies, es.AddressType) {
			r.block("unowned, deleting or unexpected EndpointSlice")
			continue
		}
		for _, e := range es.Endpoints {
			d := destination{e.TargetRef.UID, es.AddressType}
			p := members[d.uid]
			if p == nil || !expected[d].IsValid() || len(e.Addresses) != 1 || address(e.Addresses[0]) != expected[d] {
				r.block("endpoint does not match the selected Pod UID and address")
				continue
			}
			if !e.agrees(p, s, es) {
				r.block("endpoint node, target, readiness or TCP ports disagree")
				continue
			}
			found[d] = true
		}
	}
	for uid := range members {
		if len(v.IPFamilies) > 0 && !slices.ContainsFunc(v.IPFamilies, func(f string) bool { return !found[destination{uid, f}] }) {
			r.ReadyPods++
		}
	}
	if r.SelectedPods == 0 || r.ReadyPods != r.SelectedPods {
		r.block("incomplete ready endpoint coverage")
	}
	r.Membership = Membership(slices.Collect(maps.Keys(members))...)
	r.Configuration = digestRoutes(v)
	slices.Sort(r.Blockers)
	idx.cache[key] = r
	return r
}

func (idx *routeIndex) compare(p pod, row *PodPlan) {
	switch row.Strategy {
	case "retain-daemonset", "retain-mirror", "terminal":
		return
	}
	check := &RoutePlan{Services: []ServiceRoute{}}
	row.Routes = check
	others := map[serviceKey]bool{}
	for _, key := range idx.byUID[p.Metadata.UID] {
		others[key] = true
	}
	// Include secondary IPs even if the Pod has an inconsistent primary.
	add := func(raw string) {
		for _, key := range idx.byIP[address(raw)] {
			others[key] = true
		}
	}
	add(p.Status.PodIP)
	for _, ip := range p.Status.PodIPs {
		add(ip.IP)
	}
	for _, s := range row.Services {
		key := serviceKey{s.Namespace, s.Name}
		delete(others, key)
		r := idx.service(key)
		check.Services = append(check.Services, r)
		if r.Service.UID != s.UID || len(r.Blockers) > 0 {
			row.block("Service endpoint audit failed: " + s.Name)
		}
	}
	slices.SortFunc(check.Services, func(a, b ServiceRoute) int { return strings.Compare(a.Service.Name, b.Service.Name) })
	check.AdditionalServices = len(others)
	if len(others) != 0 {
		row.block("additional EndpointSlice references by Pod UID or address")
	}
	if len(row.Services) == 0 {
		row.block("no selector Service to verify for this Pod")
	}
}
