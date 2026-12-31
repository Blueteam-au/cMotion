package nativejob

import (
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// The private VM driver is the only attach-required provider for which
// the executor can independently check exclusive access on both workers.
const (
	DiskDriver   = "vdisk.cmotion.test"
	DiskVolume   = "runtime-data"
	diskCapacity = 128 << 20
)

type DiskScope struct {
	DriverUID                  string `json:"driverUID"`
	AttachmentUID              string `json:"attachmentUID"`
	SourceRegistrationUID      string `json:"sourceRegistrationUID"`
	DestinationRegistrationUID string `json:"destinationRegistrationUID"`
	AccessMode                 string `json:"accessMode"`
}

func (s Spec) Attached() bool {
	return slices.ContainsFunc(s.Members, func(m Member) bool { return m.Disk != (DiskScope{}) })
}

func (m Member) validDisk(seen map[string]bool) bool {
	return m.ClaimUID != "" && m.VolumeUID != "" && m.TargetClaimUID == "" && m.TargetVolumeUID == "" &&
		m.RetainedClaimVersion == "" && m.RetainedVolumeVersion == "" && m.Disk.valid(seen)
}

func (d DiskScope) valid(seen map[string]bool) bool {
	if d.AccessMode != "ReadWriteOnce" && d.AccessMode != "ReadWriteOncePod" {
		return false
	}
	for _, uid := range []string{d.DriverUID, d.AttachmentUID, d.SourceRegistrationUID, d.DestinationRegistrationUID} {
		if !id.MatchString(uid) || seen[uid] {
			return false
		}
		seen[uid] = true
	}
	return true
}

func attachedDisk(v plan.VolumePlan, from, to string) (DiskScope, bool) {
	if v.Driver != DiskDriver || v.DriverIdentity == nil || v.DriverIdentity.Kind != "CSIDriver" || v.DriverIdentity.Name != DiskDriver ||
		v.AttachRequired == nil || !*v.AttachRequired || !v.ClaimState.Settled() || v.Strategy != "detach-reattach" ||
		v.ClaimState.RequestedBytes != diskCapacity || v.ClaimState.VolumeBytes != diskCapacity ||
		!id.MatchString(v.Claim.UID) || !id.MatchString(v.Volume.UID) || v.Claim.UID == v.Volume.UID ||
		v.Volume.Name != DiskVolume || v.Claim.Name != "data-store-0" || len(v.AccessModes) != 1 || len(v.Registrations) != 2 ||
		!v.AliasesAudited || v.PathAudit != nil || len(v.Aliases)+len(v.OtherConsumers) > 0 ||
		!slices.Equal(v.Blockers, []string{plan.ReleaseFence}) || len(v.Attachments) != 1 {
		return DiskScope{}, false
	}
	a := v.Attachments[0]
	if a.Kind != "VolumeAttachment" || a.Node != from || !a.Healthy || !a.Attached || !Worker(from) || !Worker(to) || from == to {
		return DiskScope{}, false
	}
	d := DiskScope{DriverUID: v.DriverIdentity.UID, AttachmentUID: a.UID, AccessMode: v.AccessModes[0]}
	for _, reg := range v.Registrations {
		if reg.Kind != "CSINode" {
			return DiskScope{}, false
		}
		switch reg.Name {
		case from:
			d.SourceRegistrationUID = reg.UID
		case to:
			d.DestinationRegistrationUID = reg.UID
		default:
			return DiskScope{}, false
		}
	}
	return d, d.valid(map[string]bool{v.Claim.UID: true, v.Volume.UID: true})
}

// The final API read must identify the exact attachment established by
// the durable provider transaction. A rollback retains the original UID.
func (d DiskScope) matches(got DiskScope, observed string, moved bool) bool {
	if !id.MatchString(observed) || moved != (observed != d.AttachmentUID) {
		return false
	}
	if moved {
		d.SourceRegistrationUID, d.DestinationRegistrationUID = d.DestinationRegistrationUID, d.SourceRegistrationUID
	}
	d.AttachmentUID = observed
	return got == d
}
