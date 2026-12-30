package plan

import (
	"slices"
	"strconv"
	"strings"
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

func (i inventory) placement(p pod, r *PodPlan) {
	from, to := i.nodes[r.From], i.nodes[i.To]
	info := to.Status.NodeInfo
	if r.From == i.To || from.Metadata.UID == to.Metadata.UID || !ready(from.Status.Conditions) || !ready(to.Status.Conditions) || to.Spec.Unschedulable || to.Metadata.DeletionTimestamp != "" || from.Metadata.DeletionTimestamp != "" {
		r.block("needs distinct Ready nodes and a schedulable destination")
	}
	if info.OperatingSystem != "linux" || info.Architecture == "" || info.KernelVersion == "" || info.KubeletVersion == "" || !strings.HasPrefix(info.ContainerRuntimeVersion, "containerd://") || from.Status.NodeInfo != info {
		r.block("requires matched Linux, architecture, kernel, kubelet and containerd versions")
	}
	s := p.Spec
	if !matches(&selector{MatchLabels: s.NodeSelector}, to.Metadata.Labels) || !accepts(s.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution, to) {
		r.block("node selector or required node affinity excludes the destination")
	}
	if s.Affinity.PodAffinity != nil || s.Affinity.PodAntiAffinity != nil || len(s.TopologySpreadConstraints) > 0 {
		r.block("Pod affinity or topology spread requires scheduler evaluation")
	}
	for _, taint := range to.Spec.Taints {
		if taint.Effect == "PreferNoSchedule" {
			continue
		}
		ok := false
		for _, t := range s.Tolerations {
			if t.Effect != "" && t.Effect != taint.Effect || t.Key != "" && t.Key != taint.Key || taint.Effect == "NoExecute" && t.TolerationSeconds != nil {
				continue
			}
			if t.Operator == "Exists" || (t.Operator == "Equal" || t.Operator == "") && t.Key == taint.Key && t.Value == taint.Value {
				ok = true
				break
			}
		}
		if !ok {
			r.block("untolerated destination taint: " + taint.Key)
		}
	}
}
