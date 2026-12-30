package plan

import (
	"slices"
	"strings"
)

// NodeStorage describes API observations only. NoReportedVolumes cannot
// prove an unmount, a provider fence or the absence of out-of-band I/O.
type NodeStorage struct {
	Attachments       []NodeAttachment `json:"attachments"`
	ReportedAttached  int              `json:"reportedAttached"`
	ReportedInUse     int              `json:"reportedInUse"`
	Unmatched         int              `json:"unmatchedObservations"`
	NoReportedVolumes bool             `json:"noReportedVolumes"`
}

type NodeAttachment struct {
	Identity
	Driver      string `json:"driver"`
	VolumeUID   string `json:"volumeUID,omitempty"`
	ConsumerUID string `json:"consumerUID,omitempty"`
	Healthy     bool   `json:"healthy"`
	Attached    bool   `json:"nodeReportsAttached"`
	InUse       bool   `json:"nodeReportsInUse"`
}

func (i inventory) nodeAudit() bool {
	return i.AuditVolumes && i.AllNamespaces && strings.HasPrefix(i.Resource, "node/")
}

func (i inventory) audit(name string, rows []PodPlan) *NodeStorage {
	status := i.nodes[name].Status
	out := &NodeStorage{Attachments: []NodeAttachment{}, ReportedAttached: len(status.VolumesAttached),
		ReportedInUse: len(status.VolumesInUse)}
	// Match kubelet's CSI unique-volume name in memory. Never return the
	// provider handle, device path, attachment metadata or error message.
	attached, inUse := map[string]int{}, map[string]int{}
	for _, item := range status.VolumesAttached {
		attached[item.Name]++
	}
	for _, item := range status.VolumesInUse {
		inUse[item]++
	}
	consumers := map[string][]string{}
	for _, p := range rows {
		for _, volume := range p.Volumes {
			if uid := volume.Volume.UID; uid != "" {
				consumers[uid] = append(consumers[uid], p.UID)
			}
		}
	}
	seen := map[string]bool{}
	for _, item := range i.attachments {
		if item.Spec.NodeName == "" {
			out.Unmatched++
			continue
		}
		if item.Spec.NodeName != name {
			continue
		}
		entry := NodeAttachment{Identity: ref("VolumeAttachment", item.Metadata), Driver: item.Spec.Attacher}
		pv := i.volumes[item.Spec.Source.PersistentVolumeName]
		csi := pv.Spec.CSI
		if csi != nil && csi.Driver != "" && csi.Driver == entry.Driver && csi.VolumeHandle != "" &&
			pv.Metadata.UID != "" && pv.Metadata.DeletionTimestamp == "" {
			entry.VolumeUID = pv.Metadata.UID
			if c := consumers[entry.VolumeUID]; len(c) == 1 {
				entry.ConsumerUID = c[0]
			}
			key := "kubernetes.io/csi/" + csi.Driver + "^" + csi.VolumeHandle
			if attached[key] == 1 {
				entry.Attached = true
				delete(attached, key)
			}
			if inUse[key] == 1 {
				entry.InUse = true
				delete(inUse, key)
			}
		}
		entry.Healthy = entry.Name != "" && entry.UID != "" && !seen[entry.UID] && item.Metadata.DeletionTimestamp == "" &&
			item.Status.Attached && item.Status.AttachError == nil && item.Status.DetachError == nil
		seen[entry.UID] = true
		if !entry.Healthy || entry.ConsumerUID == "" || !entry.Attached || !entry.InUse {
			out.Unmatched++
		}
		out.Attachments = append(out.Attachments, entry)
	}
	for _, counts := range []map[string]int{attached, inUse} {
		for _, n := range counts {
			out.Unmatched += n
		}
	}
	slices.SortFunc(out.Attachments, func(a, b NodeAttachment) int { return strings.Compare(a.Name, b.Name) })
	out.NoReportedVolumes = out.Unmatched == 0 && len(out.Attachments) == 0 && out.ReportedAttached == 0 && out.ReportedInUse == 0
	return out
}
