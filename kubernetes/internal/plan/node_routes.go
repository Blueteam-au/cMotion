package plan

import (
	"net/netip"
	"slices"
)

// NodeRoutes counts EndpointSlice entries, including repeated and
// terminating observations. A single remaining reference (even to a
// retained DaemonSet) precludes a traffic-clear inventory.
type NodeRoutes struct {
	SourceObservations   int  `json:"sourceObservations"`
	RetainedObservations int  `json:"retainedDaemonSetObservations"`
	Unmatched            int  `json:"unmatchedObservations"`
	AddressRanges        int  `json:"podAddressRanges"`
	InvalidNetwork       bool `json:"invalidNodeNetwork"`
	NoSourceReferences   bool `json:"noSourceReferences"`
}

func (i inventory) auditNodeRoutes(name string, retained []Identity) *NodeRoutes {
	r := &NodeRoutes{}
	n := i.nodes[name]
	ips := map[netip.Addr]bool{}
	ranges := map[netip.Prefix]bool{}
	for _, raw := range append(slices.Clone(n.Spec.PodCIDRs), n.Spec.PodCIDR) {
		if raw == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(raw)
		if err != nil || prefix.Addr().Is4In6() {
			r.InvalidNetwork = true
			continue
		}
		ranges[prefix.Masked()] = true
	}
	r.AddressRanges = len(ranges)
	for _, addr := range n.Status.Addresses {
		if addr.Type != "InternalIP" && addr.Type != "ExternalIP" {
			continue
		}
		a := address(addr.Address)
		if !a.IsValid() {
			r.InvalidNetwork = true
			continue
		}
		ips[a] = true
	}
	members := map[string]*pod{}
	for j := range i.pods {
		p := &i.pods[j]
		if p.Spec.NodeName != name {
			continue
		}
		members[p.Metadata.UID] = p
		if a := address(p.Status.PodIP); a.IsValid() {
			ips[a] = true
		}
		for _, ip := range p.Status.PodIPs {
			if a := address(ip.IP); a.IsValid() {
				ips[a] = true
			}
		}
	}
	local := func(raw string) bool {
		a := address(raw)
		if !a.IsValid() {
			return false
		}
		if ips[a] {
			return true
		}
		for prefix := range ranges {
			if prefix.Contains(a) {
				return true
			}
		}
		return false
	}
	for _, group := range i.routes.slices {
		for _, s := range group {
			for _, e := range s.Endpoints {
				ref := e.TargetRef
				p := members[ref.UID]
				if p == nil && e.NodeName != name && !slices.ContainsFunc(e.Addresses, local) {
					continue
				}
				r.SourceObservations++
				if p == nil || ref.UID == "" || ref.Kind != "Pod" || ref.Namespace != p.Metadata.Namespace || ref.Name != p.Metadata.Name ||
					e.NodeName != name || p.Metadata.DeletionTimestamp != "" || p.Status.Phase != "Running" || len(e.Addresses) != 1 ||
					!address(e.Addresses[0]).IsValid() || address(e.Addresses[0]) != podAddresses(p)[s.AddressType] {
					r.Unmatched++
				} else if slices.ContainsFunc(retained, func(id Identity) bool { return id.UID == ref.UID }) {
					r.RetainedObservations++
				}
			}
		}
	}
	r.NoSourceReferences = r.SourceObservations == 0 && !r.InvalidNetwork
	return r
}
