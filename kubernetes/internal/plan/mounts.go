package plan

import (
	"errors"
	"slices"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
)

// PublicationAudit compares paths in two trusted mount tables. It cannot
// identify the bytes behind a mount, revoke access or authorize a writer.
type PublicationAudit struct {
	Matches        bool `json:"matchesExpectedPaths"`
	SourceWritable bool `json:"sourceWritable"`
	Publications   int  `json:"publications"`
	SourceStages   int  `json:"sourceStages"`
	OtherStages    int  `json:"otherStages"`
	Unclassified   int  `json:"unclassified"`
}

// NodeMounts covers all observed persistent publications on the evacuation
// source, including those left after the API has forgotten a Pod or PV.
type NodeMounts struct {
	Publications     int  `json:"publications"`
	Stages           int  `json:"stages"`
	Unclassified     int  `json:"unclassified"`
	Unmatched        int  `json:"unmatchedObservations"`
	NoReportedMounts bool `json:"noReportedMounts"`
}

type seenMount struct {
	node string
	mountstate.Entry
}

type mountIndex struct {
	volumes, stages, pods map[string][]seenMount
	unknown               map[string]int
	claimed               map[seenMount]bool
}

func (i *inventory) prepareMounts(names []string) error {
	if i.Mounts == nil {
		return nil
	}
	invalid := errors.New("require recent mount observations for exactly the selected workers, UIDs and boots")
	if len(i.Mounts) != len(names) || len(names) == 0 {
		return invalid
	}
	idx := &mountIndex{volumes: map[string][]seenMount{}, stages: map[string][]seenMount{}, pods: map[string][]seenMount{},
		unknown: map[string]int{}, claimed: map[seenMount]bool{}}
	observed, uids, spaces := map[string]bool{}, map[string]bool{}, map[string]bool{}
	now := time.Now()
	first, last := i.Mounts[0].ObservedAtMS, i.Mounts[0].ObservedAtMS
	for _, row := range i.Mounts {
		n := i.nodes[row.Node]
		if !slices.Contains(names, row.Node) || observed[row.Node] || uids[row.UID] || spaces[row.Namespace] ||
			n.Status.NodeInfo.OperatingSystem != "linux" || !row.Matches(n.Metadata.Name, n.Metadata.UID, n.Status.NodeInfo.BootID, now) {
			return invalid
		}
		observed[row.Node], uids[row.UID], spaces[row.Namespace] = true, true, true
		first, last = min(first, row.ObservedAtMS), max(last, row.ObservedAtMS)
		if last-first > 30_000 {
			return invalid
		}
		for _, entry := range row.Entries {
			x := seenMount{row.Node, entry}
			switch entry.Kind {
			case mountstate.Unknown:
				idx.unknown[row.Node]++
			case mountstate.StageCSI:
				idx.stages[entry.Volume] = append(idx.stages[entry.Volume], x)
			default:
				idx.volumes[entry.Volume] = append(idx.volumes[entry.Volume], x)
				idx.pods[entry.Pod] = append(idx.pods[entry.Pod], x)
			}
		}
	}
	i.mounts = idx
	return nil
}

func (i inventory) compareMounts(row *PodPlan) {
	if i.mounts == nil || row.From == "" {
		return
	}
	idx := i.mounts
	for j := range row.Volumes {
		v := &row.Volumes[j]
		pv := i.volumes[v.Volume.Name]
		a := &PublicationAudit{Unclassified: idx.unknown[row.From] + idx.unknown[i.To]}
		v.Mounts = a
		kind := ""
		var stages []seenMount
		switch {
		case pv.Spec.CSI != nil:
			kind = mountstate.CSI
			c := pv.Spec.CSI
			stages = idx.stages[mountstate.Stage(c.Driver, c.VolumeHandle, true).Volume]
			// An old EBS stage can outlive the PV that introduced it, even
			// across changes between the standard and Auto Mode drivers.
			if isEBS(c.Driver) {
				other := autoEBS
				if c.Driver == autoEBS {
					other = standardEBS
				}
				a.OtherStages += len(idx.stages[mountstate.Stage(other, c.VolumeHandle, true).Volume])
			}
		case pv.Spec.Local != nil:
			kind = mountstate.Local
		case pv.Spec.NFS != nil:
			kind = mountstate.NFS
		}
		expected := mountstate.Publication(kind, row.UID, v.Volume.Name, true)
		for _, x := range idx.volumes[expected.Volume] {
			a.Publications++
			if x.node == row.From && x.Entry == expected {
				a.SourceWritable = true
			}
		}
		for _, alias := range v.Aliases {
			a.Publications += len(idx.volumes[mountstate.VolumeKey(alias.Name)])
		}
		for _, x := range stages {
			if x.node == row.From && x.Writable {
				a.SourceStages++
			} else {
				a.OtherStages++
			}
		}
		a.Matches = row.From != i.To && kind != "" && v.Volume.UID != "" && a.SourceWritable &&
			a.Publications == 1 && a.Unclassified == 0 && a.SourceStages <= 1 && a.OtherStages == 0
		if !a.Matches {
			v.block("worker mount evidence does not confirm one writable source and no conflicting publications or stages")
			row.block("unverified volume publication: " + v.Claim.Name)
			continue
		}
		idx.claimed[seenMount{row.From, expected}] = true
		for _, x := range stages {
			idx.claimed[x] = true
		}
	}
	// Also detect an unreported publication under the right Pod UID.
	for _, x := range idx.pods[mountstate.PodKey(row.UID)] {
		if !idx.claimed[x] {
			row.block("unexpected kubelet publication for this Pod")
		}
	}
}

func (i inventory) nodeMounts(source string) *NodeMounts {
	status := &NodeMounts{}
	for _, row := range i.Mounts {
		if row.Node != source {
			continue
		}
		for _, entry := range row.Entries {
			switch entry.Kind {
			case mountstate.StageCSI:
				status.Stages++
			case mountstate.Unknown:
				status.Unclassified++
			default:
				status.Publications++
			}
			if !i.mounts.claimed[seenMount{source, entry}] {
				status.Unmatched++
			}
		}
		status.NoReportedMounts = len(row.Entries) == 0
	}
	return status
}
