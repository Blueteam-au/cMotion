package plan

import "slices"

// ClaimState contains no plugin messages, annotations or attribute values.
// Byte counts are decimal strings so JSON clients can compare large disks
// without rounding. Only positive, integral capacities are usable.
type ClaimState struct {
	RequestedBytes     int64  `json:"requestedBytes,string"`
	ReportedBytes      int64  `json:"reportedBytes,string"`
	VolumeBytes        int64  `json:"volumeBytes,string"`
	AllocatedBytes     int64  `json:"allocatedBytes,string,omitempty"`
	AllocationObserved bool   `json:"allocationObserved"`
	AccessModesMatch   bool   `json:"accessModesMatch"`
	ConditionsClear    bool   `json:"conditionsClear"`
	ResizeClear        bool   `json:"resizeClear"`
	ModificationClear  bool   `json:"modificationClear"`
	Attributes         string `json:"attributes"`
	Health             string `json:"controllerHealth"`
}

const preResizeAnnotation = "volume.alpha.kubernetes.io/pre-resize-capacity"

func claimState(c claim, pv persistentVolume) *ClaimState {
	s := c.Status
	allocated, recorded := s.AllocatedResources["storage"]
	_, pending := pv.Metadata.Annotations[preResizeAnnotation]
	r := &ClaimState{
		RequestedBytes:     storageBytes(c.Spec.Resources.Requests["storage"]),
		ReportedBytes:      storageBytes(s.Capacity["storage"]),
		VolumeBytes:        storageBytes(pv.Spec.Capacity["storage"]),
		AllocationObserved: recorded, AllocatedBytes: storageBytes(allocated),
		AccessModesMatch:  observedModes(c.Spec.AccessModes, s.AccessModes, pv.Spec.AccessModes),
		ConditionsClear:   true,
		ResizeClear:       !pending && s.ResizeStatus == nil && len(s.AllocatedResourceStatuses) == 0,
		ModificationClear: s.ModifyVolumeStatus == nil,
		Attributes:        "unconfirmed", Health: "unreported",
	}
	desired, actual, current := c.Spec.VolumeAttributesClassName, pv.Spec.VolumeAttributesClassName, s.CurrentVolumeAttributesClassName
	switch {
	case desired == nil && actual == nil && current == nil:
		r.Attributes = "none"
	case desired != nil && actual != nil && current != nil && validName(*desired) && *desired == *actual && *desired == *current && pv.Spec.CSI != nil:
		r.Attributes = "applied"
	}
	seen := map[string]bool{}
	for _, cond := range s.Conditions {
		if cond.Type == "" || seen[cond.Type] || cond.Status != "False" {
			r.ConditionsClear = false
		}
		seen[cond.Type] = true
	}
	if h := s.HealthStatus; h != nil {
		for _, cond := range h.HealthConditions {
			switch cond.Status {
			case "Healthy":
				if r.Health == "unreported" {
					r.Health = "healthy"
				}
			case "Unknown", "DataLoss", "Inaccessible", "Degraded":
				r.Health = "adverse-or-unknown"
			default:
				// Future CSI conditions are for reporting only. Don't
				// project an unfamiliar plugin status into a known one.
				if r.Health != "adverse-or-unknown" {
					r.Health = "unrecognized"
				}
			}
		}
	}
	return r
}

// A bound PV may offer more modes than the PVC requested. The controller
// should project the full PV set into PVC status. Ignore order only.
func observedModes(requested, reported, offered []string) bool {
	if len(requested) != 1 || len(reported) != len(offered) || len(offered) == 0 || len(offered) > 4 ||
		!slices.Contains(offered, requested[0]) {
		return false
	}
	seen := map[string]bool{}
	for _, mode := range offered {
		if seen[mode] || !slices.Contains(reported, mode) ||
			(mode != "ReadWriteOnce" && mode != "ReadWriteOncePod" && mode != "ReadWriteMany" && mode != "ReadOnlyMany") {
			return false
		}
		seen[mode] = true
	}
	return !seen["ReadWriteOncePod"] || len(offered) == 1
}

func (s *ClaimState) problems() []string {
	if s == nil {
		return []string{"missing PVC status comparison"}
	}
	var problems []string
	if s.RequestedBytes <= 0 || s.ReportedBytes < s.RequestedBytes || s.ReportedBytes != s.VolumeBytes ||
		s.AllocationObserved && (s.AllocatedBytes < s.RequestedBytes || s.AllocatedBytes > s.ReportedBytes) ||
		!s.AllocationObserved && s.AllocatedBytes != 0 {
		problems = append(problems, "missing or inconsistent requested, allocated, PVC or PV storage capacity")
	}
	if !s.AccessModesMatch {
		problems = append(problems, "PVC reported access modes differ from the bound volume")
	}
	if !s.ConditionsClear {
		problems = append(problems, "active or unresolved PVC condition")
	}
	if !s.ResizeClear {
		problems = append(problems, "PVC or PV resize pending, failed or unverified")
	}
	if !s.ModificationClear || s.Attributes != "none" && s.Attributes != "applied" {
		problems = append(problems, "volume modification pending or attributes class unconfirmed")
	}
	if s.Health != "unreported" && s.Health != "healthy" && s.Health != "unrecognized" {
		problems = append(problems, "controller reports adverse or unknown volume health")
	}
	return problems
}

// Settled is only an API consistency check. It cannot establish filesystem
// consistency, a backend writer fence or actual provider health.
func (s *ClaimState) Settled() bool { return len(s.problems()) == 0 }
