package plan

import (
	"maps"
	"slices"
	"strconv"
	"strings"
)

// NodeFit covers only the observed worker constraints. SourceHostname
// describes a mismatch even when a prior lab move may account for it.
// Neither result authorizes editing the Pod or skipping the scheduler.
type NodeFit string

const (
	NodeMatch      NodeFit = "match"
	SourceHostname NodeFit = "source-hostname"
	NodeBlocked    NodeFit = "blocked"
)

func ready(cs []condition) bool {
	return slices.ContainsFunc(cs, func(c condition) bool { return c.Type == "Ready" && c.Status == "True" })
}

// In policy/v1 a null selector matches no Pods and {} matches all.
func matches(s *selector, labels map[string]string) bool {
	if s == nil {
		return false
	}
	for k, v := range s.MatchLabels {
		if l, ok := labels[k]; !ok || l != v {
			return false
		}
	}
	return requirements(s.MatchExpressions, labels)
}
func requirements(rs []requirement, labels map[string]string) bool {
	for _, r := range rs {
		value, exists := labels[r.Key]
		switch r.Operator {
		case "In":
			if !exists || !slices.Contains(r.Values, value) {
				return false
			}
		case "NotIn":
			if slices.Contains(r.Values, value) && exists {
				return false
			}
		case "Exists":
			if !exists {
				return false
			}
		case "DoesNotExist":
			if exists {
				return false
			}
		case "Gt", "Lt":
			if len(r.Values) != 1 {
				return false
			}
			a, e1 := strconv.ParseInt(value, 10, 64)
			b, e2 := strconv.ParseInt(r.Values[0], 10, 64)
			if e1 != nil || e2 != nil || r.Operator == "Gt" && a <= b || r.Operator == "Lt" && a >= b {
				return false
			}
		default:
			return false
		}
	}
	return true
}
func accepts(t *terms, n node) bool {
	if t == nil {
		return true
	}
	for _, term := range t.NodeSelectorTerms {
		if len(term.MatchExpressions)+len(term.MatchFields) == 0 {
			continue
		}
		if !requirements(term.MatchExpressions, n.Metadata.Labels) {
			continue
		}
		ok := true
		for _, r := range term.MatchFields {
			if r.Key != "metadata.name" || (r.Operator != "In" && r.Operator != "NotIn") || len(r.Values) != 1 || !requirements([]requirement{r}, map[string]string{"metadata.name": n.Metadata.Name}) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// The scheduler includes nodes with a finite NoExecute toleration for
// spread. For the actual destination require a durable toleration.
func tolerates(p *pod, key, value, effect string, durable bool) bool {
	for _, t := range p.Spec.Tolerations {
		if t.Effect != "" && t.Effect != effect || t.Key != "" && t.Key != key || durable && effect == "NoExecute" && t.TolerationSeconds != nil {
			continue
		}
		if t.Operator == "Exists" || (t.Operator == "Equal" || t.Operator == "") && t.Key == key && t.Value == value {
			return true
		}
	}
	return false
}

func (i inventory) placement(p pod, r *PodPlan) {
	from, to := i.nodes[r.From], i.nodes[i.To]
	info, sourceInfo := to.Status.NodeInfo, from.Status.NodeInfo
	// Boot identities bind evidence to a worker. Different boots are
	// expected across compatible workers.
	info.BootID, sourceInfo.BootID = "", ""
	r.NodeFit = NodeMatch
	if r.From == i.To || from.Metadata.UID == to.Metadata.UID || !ready(from.Status.Conditions) || !ready(to.Status.Conditions) || to.Spec.Unschedulable || to.Metadata.DeletionTimestamp != "" || from.Metadata.DeletionTimestamp != "" {
		r.NodeFit = NodeBlocked
		r.block("needs distinct Ready nodes and a schedulable destination")
	}
	if info.OperatingSystem != "linux" || info.Architecture == "" || info.KernelVersion == "" || info.KubeletVersion == "" || !strings.HasPrefix(info.ContainerRuntimeVersion, "containerd://") || sourceInfo != info {
		r.NodeFit = NodeBlocked
		r.block("requires matched Linux, architecture, kernel, kubelet and containerd versions")
	}
	s := p.Spec
	affinity := accepts(s.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution, to)
	if !matches(&selector{MatchLabels: s.NodeSelector}, to.Metadata.Labels) || !affinity {
		const host = "kubernetes.io/hostname"
		others := maps.Clone(s.NodeSelector)
		delete(others, host)
		if r.NodeFit == NodeMatch && affinity && s.RuntimeClassName == "cmotion" && s.NodeSelector[host] == r.From &&
			from.Metadata.Labels[host] == r.From && to.Metadata.Labels[host] == i.To &&
			matches(&selector{MatchLabels: others}, to.Metadata.Labels) {
			r.NodeFit = SourceHostname
		} else {
			r.NodeFit = NodeBlocked
		}
		r.block("node selector or required node affinity excludes the destination")
	}
	if i.topology != nil {
		i.auditTopology(p, r)
	} else if s.Affinity.PodAffinity != nil || s.Affinity.PodAntiAffinity != nil || len(s.TopologySpreadConstraints) > 0 {
		r.NodeFit = NodeBlocked
		r.block("Pod affinity or topology spread requires scheduler evaluation")
	}
	for _, taint := range to.Spec.Taints {
		if taint.Effect == "PreferNoSchedule" {
			continue
		}
		if !tolerates(&p, taint.Key, taint.Value, taint.Effect, true) {
			r.NodeFit = NodeBlocked
			r.block("untolerated destination taint: " + taint.Key)
		}
	}
}
