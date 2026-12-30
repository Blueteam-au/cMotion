package plan

import (
	"context"
	"errors"
	"slices"
)

// The extra reads are opt-in. The wider inventory is used only for placement
// and resident capacity. It must not expand the reported workload or the
// set of controller, storage, traffic or budget objects we read.
type topologyInventory struct {
	pods       []pod
	namespaces map[string]meta
	moving     map[string]bool
}

type podAffinity struct {
	Required  []affinityTerm `json:"requiredDuringSchedulingIgnoredDuringExecution"`
	Preferred []struct{}     `json:"preferredDuringSchedulingIgnoredDuringExecution"`
}

type affinityTerm struct {
	TopologyKey                                   string
	LabelSelector, NamespaceSelector              *selector
	Namespaces, MatchLabelKeys, MismatchLabelKeys []string
}

// PlacementAudit contains counts only. In particular, a caller checking
// one namespace does not receive other namespaces' names, labels or UIDs.
// Compatible describes these hard topology checks, not overall NodeFit.
type PlacementAudit struct {
	Compatible           bool          `json:"compatible"`
	RequiredAffinity     int           `json:"requiredAffinity"`
	RequiredAntiAffinity int           `json:"requiredAntiAffinity"`
	MissingAffinity      int           `json:"missingAffinity"`
	IncomingConflicts    int           `json:"incomingConflicts"`
	ExistingConflicts    int           `json:"existingConflicts"`
	PreferredTerms       int           `json:"preferredTerms"`
	SoftSpread           int           `json:"softSpread"`
	HardSpread           []SpreadAudit `json:"hardSpread,omitempty"`
}

func activeBound(p *pod) bool {
	return p.Spec.NodeName != "" && p.Status.Phase != "Succeeded" && p.Status.Phase != "Failed"
}

func migrating(p pod) bool {
	if _, mirror := p.Metadata.Annotations["kubernetes.io/config.mirror"]; mirror || !activeBound(&p) {
		return false
	}
	return !slices.ContainsFunc(p.Metadata.OwnerReferences, func(o owner) bool { return o.Controller && o.Kind == "DaemonSet" })
}

func (i *inventory) readTopology(ctx context.Context, k reader) error {
	var spaces []struct{ Metadata meta }
	var nodes []node
	t := &topologyInventory{namespaces: map[string]meta{}, moving: map[string]bool{}}
	if err := list(ctx, k, false, "namespaces", &spaces); err != nil {
		return err
	}
	if err := list(ctx, k, false, "nodes", &nodes); err != nil {
		return err
	}
	if err := list(ctx, k, true, "pods", &t.pods); err != nil {
		return err
	}
	uids := map[string]bool{}
	valid := func(m *meta) bool {
		if m.UID == "" || uids[m.UID] || !validName(m.Name) {
			return false
		}
		uids[m.UID] = true
		return true
	}
	for _, space := range spaces {
		m := space.Metadata
		if !valid(&m) || m.Namespace != "" || t.namespaces[m.Name].UID != "" {
			return errors.New("ambiguous Namespace placement inventory")
		}
		t.namespaces[m.Name] = m
	}
	if len(spaces) == 0 || !i.AllNamespaces && t.namespaces[i.Namespace].UID == "" {
		return errors.New("missing scoped Namespace in placement inventory")
	}
	for _, n := range nodes {
		m := n.Metadata
		if !valid(&m) || m.Namespace != "" || i.nodes[m.Name].Metadata.UID != "" || m.DeletionTimestamp != "" {
			return errors.New("ambiguous or retiring Node in placement inventory")
		}
		i.nodes[m.Name] = n
	}
	names := make(map[string]bool, len(t.pods))
	for idx := range t.pods {
		p := &t.pods[idx]
		m := &p.Metadata
		key := m.Namespace + "/" + m.Name
		if !valid(m) || names[key] || t.namespaces[m.Namespace].UID == "" || activeBound(p) && i.nodes[p.Spec.NodeName].Metadata.UID == "" {
			return errors.New("incomplete or ambiguous placement inventory for Pods")
		}
		names[key] = true
		if !i.AllNamespaces && m.Namespace == i.Namespace {
			i.pods = append(i.pods, *p)
		}
	}
	if i.AllNamespaces {
		i.pods = t.pods
	}
	i.topology = t
	return nil
}

func required(r *podAffinity) []affinityTerm {
	if r == nil {
		return nil
	}
	return r.Required
}

func validSelector(s *selector) bool {
	if s == nil {
		return true
	}
	if _, empty := s.MatchLabels[""]; empty {
		return false
	}
	for _, r := range s.MatchExpressions {
		if r.Key == "" {
			return false
		}
		switch r.Operator {
		case "In", "NotIn":
			if len(r.Values) == 0 {
				return false
			}
		case "Exists", "DoesNotExist":
			if len(r.Values) != 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// Kubernetes projects label keys into matchExpressions on admission. Never
// guess a value from a label changed after admission or silently assume
// support for a feature that the API server may have disabled.
func admittedSelector(s *selector, labels map[string]string, match, mismatch []string) bool {
	if !validSelector(s) {
		return false
	}
	seen := map[string]bool{}
	for _, group := range []struct {
		keys []string
		op   string
	}{{match, "In"}, {mismatch, "NotIn"}} {
		for _, key := range group.keys {
			if s == nil || key == "" || seen[key] {
				return false
			}
			seen[key] = true
			if _, ok := s.MatchLabels[key]; ok {
				return false
			}
			v, exists := labels[key]
			found := false
			for _, r := range s.MatchExpressions {
				if r.Key != key {
					continue
				}
				if found || !exists || r.Operator != group.op || len(r.Values) != 1 || r.Values[0] != v {
					return false
				}
				found = true
			}
			if exists != found {
				return false
			}
		}
	}
	return true
}

func (a affinityTerm) valid(m *meta) bool {
	return a.TopologyKey != "" && validSelector(a.NamespaceSelector) &&
		admittedSelector(a.LabelSelector, m.Labels, a.MatchLabelKeys, a.MismatchLabelKeys)
}

func (t *topologyInventory) matchesTerm(a affinityTerm, owner, peer *meta) bool {
	if !matches(a.LabelSelector, peer.Labels) {
		return false
	}
	if len(a.Namespaces) == 0 && a.NamespaceSelector == nil {
		return owner.Namespace == peer.Namespace
	}
	return slices.Contains(a.Namespaces, peer.Namespace) || matches(a.NamespaceSelector, t.namespaces[peer.Namespace].Labels)
}

func (i inventory) auditTopology(p pod, r *PodPlan) {
	t := i.topology
	target := i.nodes[i.To].Metadata.Labels
	affinity := required(p.Spec.Affinity.PodAffinity)
	anti := required(p.Spec.Affinity.PodAntiAffinity)
	result := &PlacementAudit{Compatible: true, RequiredAffinity: len(affinity), RequiredAntiAffinity: len(anti)}
	r.Placement = result
	fail := func(reason string) {
		result.Compatible = false
		r.NodeFit = NodeBlocked
		r.block(reason)
	}
	if t.namespaces[p.Metadata.Namespace].DeletionTimestamp != "" {
		fail("workload namespace is terminating")
	}
	for _, rules := range []*podAffinity{p.Spec.Affinity.PodAffinity, p.Spec.Affinity.PodAntiAffinity} {
		if rules == nil {
			continue
		}
		result.PreferredTerms += len(rules.Preferred)
		for _, a := range rules.Required {
			if _, ok := target[a.TopologyKey]; !ok || !a.valid(&p.Metadata) {
				fail("missing destination topology or unsupported Pod affinity selector")
				return
			}
		}
	}
	satisfied := make([]bool, len(affinity))
	for j := range t.pods {
		other := &t.pods[j]
		if !activeBound(other) {
			continue
		}
		own := other.Metadata.UID == p.Metadata.UID
		// The lab evicts before controller replacement.
		if own && len(p.Metadata.OwnerReferences) > 0 {
			continue
		}
		from := i.nodes[other.Spec.NodeName].Metadata.Labels
		moving := t.moving[other.Metadata.UID]
		// Like the scheduler, only witnesses matching every required
		// affinity term contribute to any topology pair. Require stable
		// peers even if a bootstrap self-affinity exception could apply.
		if len(affinity) > 0 && !moving && !own && other.Metadata.DeletionTimestamp == "" &&
			t.namespaces[other.Metadata.Namespace].DeletionTimestamp == "" &&
			!slices.ContainsFunc(affinity, func(a affinityTerm) bool { return !t.matchesTerm(a, &p.Metadata, &other.Metadata) }) {
			for k, a := range affinity {
				if v, ok := from[a.TopologyKey]; ok && target[a.TopologyKey] == v {
					satisfied[k] = true
				}
			}
		}
		// A peer may still be on its current node or may have moved
		// first. A standalone source can overlap its own candidate.
		conflicts := func(a affinityTerm) bool {
			v, ok := from[a.TopologyKey]
			w, known := target[a.TopologyKey]
			if !ok || !known {
				fail("missing topology label for a matching anti-affinity rule")
				return true
			}
			return v == w || moving && !own
		}
		for _, a := range anti {
			if t.matchesTerm(a, &p.Metadata, &other.Metadata) && conflicts(a) {
				result.IncomingConflicts++
			}
		}
		for _, a := range required(other.Spec.Affinity.PodAntiAffinity) {
			if !a.valid(&other.Metadata) {
				fail("unsupported existing Pod anti-affinity selector")
				return
			}
			if t.matchesTerm(a, &other.Metadata, &p.Metadata) && conflicts(a) {
				result.ExistingConflicts++
			}
		}
	}
	for _, ok := range satisfied {
		if !ok {
			result.MissingAffinity++
		}
	}
	if result.MissingAffinity > 0 {
		fail("required Pod affinity has no stationary matching peer in a destination topology")
	}
	if result.IncomingConflicts > 0 {
		fail("required Pod anti-affinity conflicts with an observed or migrating peer")
	}
	if result.ExistingConflicts > 0 {
		fail("another Pod's required anti-affinity excludes the replacement")
	}
	i.auditSpread(p, result, fail)
}
