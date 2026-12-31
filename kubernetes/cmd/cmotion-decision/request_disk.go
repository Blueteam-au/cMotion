package main

import (
	"crypto/sha256"
	"fmt"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
)

const guestDiskHandle = "cmotion-guest-disk"

var guestDiskStage = mountstate.Stage(nativejob.DiskDriver, guestDiskHandle, true).Volume

// Only the isolated ext4 medium has the independent provider, kernel and
// mount witnesses required to execute an attach-required request.
func requestDisk(s nativejob.Spec, m nativejob.Member, t task, p *csifence.Observation, moved bool) bool {
	if m.Disk == (nativejob.DiskScope{}) {
		return p == nil
	}
	a, b := s.Source.Name, s.Destination.Name
	node, other := a, b
	if moved {
		node, other = b, a
	}
	if p == nil || t.Name != m.Name || t.Node != node || (t.UID != m.UID) != moved || p.Published(p.Binding, node, other, t.UID) != nil {
		return false
	}
	d := m.Disk
	return guestMedium(p.Binding) && p.Binding.DriverUID == d.DriverUID &&
		p.Binding.ClaimUID == m.ClaimUID && p.Binding.VolumeUID == m.VolumeUID && p.Binding.AccessMode == d.AccessMode &&
		p.Registrations[a] == d.SourceRegistrationUID+"/"+a &&
		p.Registrations[b] == d.DestinationRegistrationUID+"/"+b && (p.Attachments[0].UID != d.AttachmentUID) == moved
}

func guestMedium(b csifence.Binding) bool {
	medium := fmt.Sprintf("%x", sha256.Sum256([]byte(nativejob.DiskDriver+"/"+guestDiskHandle+"/"+b.FilesystemID)))
	return b.Driver == nativejob.DiskDriver && b.StageKey == guestDiskStage && b.VolumeKey == medium
}

func requestOwnerDisk(s nativejob.Spec, o owner, moved bool) bool {
	for _, m := range s.Members {
		if m.Disk != (nativejob.DiskScope{}) {
			return o.Kind == "StatefulSet" && o.Storage == "csi" && requestMounts(s, m, o.MountScope, o.Storage) &&
				requestDisk(s, m, o.Task, o.Publication, moved)
		}
	}
	return false
}
