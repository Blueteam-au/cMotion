package plan

import (
	"errors"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
)

// CSIAudit exposes capability flags and comparisons, never provider IDs,
// topology, version strings, receipt digests or the raw publication list.
type CSIAudit struct {
	Health           *CSIVolumeHealth      `json:"nodeStats,omitempty"`
	Source           CSINodeCheck          `json:"source"`
	Destination      CSINodeCheck          `json:"destination"`
	SameVersion      bool                  `json:"sameVersion"`
	SameCapabilities bool                  `json:"sameNodeCapabilities"`
	Controller       *csistatus.Controller `json:"controller,omitempty"`
	Publication      *CSIComparison        `json:"publication,omitempty"`
}

type CSINodeCheck struct {
	Identity              bool `json:"identityMatches"`
	Topology              bool `json:"topologyMatches"`
	Limit                 bool `json:"limitMatches"`
	Stage                 bool `json:"stage"`
	SingleNodeMultiWriter bool `json:"singleNodeMultiWriter"`
	VolumeMountGroup      bool `json:"volumeMountGroup"`
}

type CSIComparison struct {
	CapacityBytes int64  `json:"capacityBytes,string,omitempty"`
	Capacity      string `json:"capacity"`
	Nodes         int    `json:"reportedNodeCount"`
	Matches       bool   `json:"matches"`
	Abnormal      bool   `json:"abnormal"`
}

// A zero CSI capacity means unknown, which is legitimate for some
// shared filesystems. It is never evidence of a matching block disk.
func capacityComparison(bytes int64, s *ClaimState) string {
	if bytes == 0 {
		return "unknown"
	}
	if bytes > 0 && s != nil && bytes == s.VolumeBytes {
		return "matches-pv"
	}
	return "mismatch"
}

func (q CSIComparison) CapacityConsistent(s *ClaimState, attached bool) bool {
	return q.Capacity == capacityComparison(q.CapacityBytes, s) &&
		(q.Capacity == "matches-pv" || q.Capacity == "unknown" && !attached)
}

func (i inventory) checkCSINode(v *VolumePlan, n *csistatus.Node) CSINodeCheck {
	result := CSINodeCheck{Stage: n.Stage, SingleNodeMultiWriter: n.SingleNodeMultiWriter, VolumeMountGroup: n.VolumeMountGroup}
	matches := 0
	for _, reg := range i.registrations {
		if reg.Metadata.Name != n.Name || reg.Metadata.UID == "" || reg.Metadata.DeletionTimestamp != "" {
			continue
		}
		for _, d := range reg.Spec.Drivers {
			if d.Name != v.Driver {
				continue
			}
			matches++
			result.Identity = n.ID == csistatus.NodeID(d.NodeID)
			limit := d.Allocatable.Count
			result.Limit = limit == nil && n.Limit == 0 || limit != nil && *limit > 0 && n.Limit == *limit
			segments := map[string]string{}
			for _, k := range d.TopologyKeys {
				if value := i.nodes[n.Name].Metadata.Labels[k]; k != "" && value != "" {
					segments[k] = value
				}
			}
			result.Topology = len(segments) == len(d.TopologyKeys) && n.Topology == csistatus.Topology(segments)
		}
	}
	if matches != 1 || !result.Identity || !result.Topology || !result.Limit {
		v.block("live CSI node identity, topology or volume limit differs from registration on " + n.Name)
	}
	return result
}

type driverScope struct {
	health   map[string]nodeReading
	nodes    map[string]csistatus.Receipt
	control  csistatus.Receipt
	volumes  map[string]csistatus.Publication
	selected map[string]bool
	used     map[string]bool
}

var errCSIScope = errors.New("require fresh CSI observations for exactly the selected drivers and workers, with complete volume coverage for each queried driver")

func (i inventory) compareCSI(r *Report) error {
	now := time.Now()
	drivers := map[string]*driverScope{}
	for _, item := range i.CSI {
		if !item.Fresh(now) {
			return errCSIScope
		}
		d := drivers[item.Driver]
		if d == nil {
			d = &driverScope{
				health: map[string]nodeReading{}, nodes: map[string]csistatus.Receipt{},
				volumes: map[string]csistatus.Publication{}, selected: map[string]bool{}, used: map[string]bool{},
			}
			drivers[item.Driver] = d
		}
		if n := item.Node; n != nil {
			if d.nodes[n.Name].Node != nil {
				return errCSIScope
			}
			if err := i.indexHealth(d, item); err != nil {
				return err
			}
			d.nodes[n.Name] = item
		} else {
			if d.control.Controller != nil {
				return errCSIScope
			}
			d.control = item
			for _, p := range item.Controller.Publications {
				d.volumes[p.Volume] = p
			}
		}
	}
	if len(drivers) == 0 {
		return errCSIScope
	}
	for j := range r.Pods {
		p := &r.Pods[j]
		for index := range p.Volumes {
			v := &p.Volumes[index]
			pv := i.volumes[v.Volume.Name]
			if pv.Spec.CSI == nil {
				continue
			}
			d := drivers[v.Driver]
			if d == nil || d.nodes[p.From].Node == nil || d.nodes[i.To].Node == nil || p.From == i.To {
				return errCSIScope
			}
			d.used[p.From], d.used[i.To] = true, true
			src, dst := d.nodes[p.From], d.nodes[i.To]
			a := &CSIAudit{Source: i.checkCSINode(v, src.Node), Destination: i.checkCSINode(v, dst.Node),
				SameVersion: src.Version == dst.Version && (d.control.Controller == nil || d.control.Version == src.Version),
				SameCapabilities: src.Node.Stage == dst.Node.Stage && src.Node.VolumeMountGroup == dst.Node.VolumeMountGroup &&
					src.Node.SingleNodeMultiWriter == dst.Node.SingleNodeMultiWriter}
			v.CSI = a
			// Our qualified filesystem layout requires an observable global
			// mount for a staging driver. CSI can also implement staging without
			// a mount. Such a driver needs a different source-release witness.
			if m := v.Mounts; m != nil && (a.Source.Stage != a.Destination.Stage || a.Source.Stage != (m.SourceStages == 1)) {
				m.Matches = false
				v.block("CSI staging capability and observed filesystem staging layout do not agree")
				p.block("unverified volume publication: " + v.Claim.Name)
			}
			id := csistatus.VolumeID(pv.Spec.CSI.VolumeHandle)
			if src.Node.Health != nil {
				if err := d.compareHealth(v, p.From, p.UID, id); err != nil {
					return err
				}
			}
			if !a.SameVersion || !a.SameCapabilities || src.Node.ID == dst.Node.ID {
				v.block("inconsistent CSI plugin versions, node capabilities or node identities")
			}
			if d.control.Controller == nil {
				continue
			}
			controller := *d.control.Controller
			controller.Publications = nil
			a.Controller = &controller
			if v.AttachRequired == nil || *v.AttachRequired != controller.Publish {
				v.block("CSI publish capability and attach requirement disagree or are unverified")
			}
			if len(d.volumes) == 0 {
				continue
			}
			pub, ok := d.volumes[id]
			if !ok {
				return errCSIScope
			}
			d.selected[id] = true
			// A single-writer attached volume must report exactly the
			// source. Non-attaching volumes cannot prove node unpublish here.
			matches := v.AttachRequired != nil && controller.Publish == *v.AttachRequired &&
				(controller.Publish && len(pub.Nodes) == 1 && pub.Nodes[0] == src.Node.ID ||
					!controller.Publish && len(pub.Nodes) == 0)
			a.Publication = &CSIComparison{Nodes: len(pub.Nodes), Matches: matches, Abnormal: pub.Abnormal,
				CapacityBytes: pub.CapacityBytes, Capacity: capacityComparison(pub.CapacityBytes, v.ClaimState)}
			if !a.Publication.CapacityConsistent(v.ClaimState, controller.Publish) {
				v.block("CSI controller capacity differs from the PV or is unreported for an attached disk")
			}
			if !matches || pub.Abnormal {
				v.block("CSI controller returned unexpected publications or an abnormal condition")
			}
		}
	}
	for _, d := range drivers {
		if len(d.health) != 0 || len(d.used) == 0 || len(d.used) != len(d.nodes) || len(d.selected) != len(d.volumes) {
			return errCSIScope
		}
	}
	r.CSIAudited = true
	r.Requirements = append(r.Requirements, "CSI capabilities and reported publications cannot prove unmount, data consistency or exclusive ownership. Verify provider release separately")
	return nil
}
