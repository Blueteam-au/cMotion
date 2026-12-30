package plan

import (
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
)

// The units identify what the node plugin reported. The totals may
// describe a whole shared backend. They do not validate PVC sizing.
type CSIVolumeHealth struct {
	Mount  bool   `json:"matchesPublication"`
	Bytes  bool   `json:"reportsBytes"`
	Inodes bool   `json:"reportsInodes"`
	Status string `json:"condition"`
}

type nodeReading struct {
	node string
	csistatus.Reading
}

func (i inventory) indexHealth(d *driverScope, r csistatus.Receipt) error {
	n := r.Node
	if n.Health == nil {
		return nil
	}
	// A destination in this plan cannot already publish a selected volume.
	if n.Name == i.To || i.mounts == nil {
		return errCSIScope
	}
	for _, m := range i.Mounts {
		delta := m.ObservedAtMS - r.ObservedAtMS
		if m.Node != n.Name || m.WorkerKey() != n.Health.Worker || delta < -30000 || delta > 30000 {
			continue
		}
		for _, v := range n.Health.Volumes {
			if _, found := d.health[v.Volume]; found {
				return errCSIScope
			}
			d.health[v.Volume] = nodeReading{n.Name, v}
		}
		return nil
	}
	return errCSIScope
}

func (d *driverScope) compareHealth(v *VolumePlan, node, uid, handle string) error {
	reading, ok := d.health[handle]
	if !ok || reading.node != node || reading.Pod != mountstate.PodKey(uid) || reading.PV != mountstate.VolumeKey(v.Volume.Name) || v.Mounts == nil {
		return errCSIScope
	}
	delete(d.health, handle)
	v.CSI.Health = &CSIVolumeHealth{Mount: v.Mounts.Matches, Bytes: reading.Bytes, Inodes: reading.Inodes, Status: reading.Status}
	if reading.Status == csistatus.Abnormal {
		v.block("CSI node reports an abnormal volume condition")
	}
	if !v.Mounts.Matches {
		v.block("CSI node statistics lack an unambiguous writable source publication")
	}
	return nil
}
