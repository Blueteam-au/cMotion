package plan

import "slices"

type spreadConstraint struct {
	MaxSkew                              int
	MinDomains                           *int
	TopologyKey, WhenUnsatisfiable       string
	NodeAffinityPolicy, NodeTaintsPolicy string
	LabelSelector                        *selector
	MatchLabelKeys                       []string
}

// SpreadAudit is in spec order, omitting soft constraints. Domains is the
// number of eligible topology values, not the number of eligible Nodes.
type SpreadAudit struct {
	Domains        int `json:"domains"`
	MinimumDomains int `json:"minimumDomains"`
	MaximumSkew    int `json:"maximumSkew"`
	WorstSkew      int `json:"worstSkew"`
}

func (c spreadConstraint) valid(p *pod) bool {
	// Empty and absent selectors have special scheduler semantics and
	// cannot establish an independently countable workload population.
	policy := func(value string) bool { return value == "" || value == "Honor" || value == "Ignore" }
	return c.WhenUnsatisfiable == "DoNotSchedule" && c.TopologyKey != "" && c.MaxSkew > 0 &&
		(c.MinDomains == nil || *c.MinDomains > 0) && policy(c.NodeAffinityPolicy) && policy(c.NodeTaintsPolicy) &&
		c.LabelSelector != nil && len(c.LabelSelector.MatchLabels)+len(c.LabelSelector.MatchExpressions) > 0 &&
		admittedSelector(c.LabelSelector, p.Metadata.Labels, c.MatchLabelKeys, nil)
}

func (c spreadConstraint) includes(p *pod, n node) bool {
	if c.NodeAffinityPolicy != "Ignore" && (!matches(&selector{MatchLabels: p.Spec.NodeSelector}, n.Metadata.Labels) ||
		!accepts(p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution, n)) {
		return false
	}
	if c.NodeTaintsPolicy == "Honor" {
		for _, t := range n.Spec.Taints {
			if (t.Effect == "NoSchedule" || t.Effect == "NoExecute") && !tolerates(p, t.Key, t.Value, t.Effect, false) {
				return false
			}
		}
	}
	return true
}

func (i inventory) auditSpread(p pod, result *PlacementAudit, fail func(string)) {
	hard := []spreadConstraint{}
	for _, c := range p.Spec.TopologySpreadConstraints {
		if c.WhenUnsatisfiable == "ScheduleAnyway" {
			result.SoftSpread++
			continue
		}
		if !c.valid(&p) {
			fail("unsupported hard topology spread constraint or selector")
			return
		}
		hard = append(hard, c)
	}
	for _, c := range hard {
		counts := map[string]int{}
		domain := map[string]string{}
		for name, n := range i.nodes {
			if !c.includes(&p, n) || slices.ContainsFunc(hard, func(h spreadConstraint) bool {
				_, ok := n.Metadata.Labels[h.TopologyKey]
				return !ok
			}) {
				continue
			}
			value := n.Metadata.Labels[c.TopologyKey]
			domain[name] = value
			counts[value] = 0
		}
		to, known := domain[i.To]
		if !known {
			fail("destination excluded from eligible topology spread domains")
			return
		}
		// All other selected peers may have reached this destination
		// first. Their departure can only decrease counts elsewhere.
		// Terminating Pods contribute nothing to PodTopologySpread.
		for j := range i.topology.pods {
			peer := &i.topology.pods[j]
			if !activeBound(peer) || peer.Metadata.UID == p.Metadata.UID || peer.Metadata.DeletionTimestamp != "" ||
				peer.Metadata.Namespace != p.Metadata.Namespace || !matches(c.LabelSelector, peer.Metadata.Labels) {
				continue
			}
			if i.topology.moving[peer.Metadata.UID] {
				counts[to]++
			} else if value, ok := domain[peer.Spec.NodeName]; ok {
				counts[value]++
			}
		}
		a := SpreadAudit{Domains: len(counts), MinimumDomains: 1, MaximumSkew: c.MaxSkew}
		if c.MinDomains != nil {
			a.MinimumDomains = *c.MinDomains
		}
		self := 0
		if matches(c.LabelSelector, p.Metadata.Labels) {
			self = 1
		}
		skew := func() int {
			minimum := 0
			if a.Domains >= a.MinimumDomains {
				minimum = counts[to]
				for _, v := range counts {
					minimum = min(minimum, v)
				}
			}
			return counts[to] + self - minimum
		}
		a.WorstSkew = skew()
		// The source may still count during standalone sandbox staging.
		// Require both that state and a post-retirement handoff to fit.
		if from, ok := domain[p.Spec.NodeName]; ok && len(p.Metadata.OwnerReferences) == 0 {
			counts[from] += self
			a.WorstSkew = max(a.WorstSkew, skew())
		}
		result.HardSpread = append(result.HardSpread, a)
		if a.WorstSkew > c.MaxSkew {
			fail("hard topology spread can exceed maxSkew during serial migration")
		}
	}
}
