package csifence

import (
	"errors"
	"maps"
)

// Share is a joint observation of a non-attaching CSI volume and a dedicated,
// externally fenced export. Backend and Epoch are opaque fingerprints of the
// export service and its current (or most recently stopped) serving instance.
// Access is an exhaustive list of workers allowed by the backend.
type Share struct {
	Binding                Binding
	Backend, Epoch         string
	NonAttaching, Verified bool
	Access, Aliases        []string
	Consumers              []Consumer
	Attachments            []Attachment
	Mounts                 []Mount
	Registrations          map[string]string
}

func (s *Share) valid(b Binding, a, z string) bool {
	return s != nil && s.Binding == b && s.NonAttaching && s.Verified && b.ClaimUID != "" &&
		b.StageKey == "" && b.VolumeUID != "" && b.Driver != "" && b.DriverUID != "" && keyPattern.MatchString(b.VolumeKey) &&
		keyPattern.MatchString(b.FilesystemID) && keyPattern.MatchString(s.Backend) && keyPattern.MatchString(s.Epoch) &&
		(b.AccessMode == "ReadWriteOnce" || b.AccessMode == "ReadWriteOncePod" || b.AccessMode == "ReadWriteMany") &&
		a != "" && z != "" && a != z && len(s.Registrations) == 2 && s.Registrations[a] != "" &&
		s.Registrations[z] != "" && s.Registrations[a] != s.Registrations[z] &&
		s.Access != nil && s.Aliases != nil && len(s.Aliases) == 0 && s.Mounts != nil &&
		s.Attachments != nil && len(s.Attachments) == 0 && len(s.Consumers) == 1
}

// Published requires verified backend access and a single mounted consumer
// even for a ReadWriteMany claim.
func (s *Share) Published(b Binding, node, other, pod string) error {
	if !s.valid(b, node, other) || pod == "" || len(s.Access) != 1 || s.Access[0] != node ||
		s.Consumers[0] != (Consumer{pod, node, false}) || len(s.Mounts) != 1 || s.Mounts[0] != (Mount{pod, node}) {
		return errors.New("unverified exclusive export publication")
	}
	return nil
}

func (s *Share) same(other *Share) bool {
	return s.Backend == other.Backend && maps.Equal(s.Registrations, other.Registrations)
}

// Revoked requires positive confirmation of the original export's shutdown
// while the sole new consumer waits unscheduled and no worker has a mount.
func (s *Share) Revoked(source *Share, from, to, pod string) error {
	if source == nil || len(source.Consumers) != 1 || source.Published(source.Binding, from, to, source.Consumers[0].PodUID) != nil ||
		!s.valid(source.Binding, from, to) || !s.same(source) || s.Epoch != source.Epoch ||
		pod == "" || pod == source.Consumers[0].PodUID || s.Consumers[0] != (Consumer{pod, "", true}) ||
		len(s.Access) != 0 || len(s.Mounts) != 0 {
		return errors.New("export, consumer or mount not released")
	}
	return nil
}

// Granted is checked before scheduling. A new export instance must allow
// only the destination. A missing attachment object is never a grant.
func (s *Share) Granted(source, off *Share, from, to, pod string) error {
	if off.Revoked(source, from, to, pod) != nil || !s.valid(source.Binding, from, to) || !s.same(source) ||
		s.Epoch == source.Epoch || s.Consumers[0] != off.Consumers[0] || len(s.Mounts) != 0 ||
		len(s.Access) != 1 || s.Access[0] != to {
		return errors.New("unverified export grant or premature publication")
	}
	return nil
}

// Republished checks the exact consumer and export instance after kubelet
// has mounted the volume, before granting a container restore.
func (s *Share) Republished(source, off, grant *Share, from, to, pod string) error {
	if grant.Granted(source, off, from, to, pod) != nil || s.Published(source.Binding, to, from, pod) != nil ||
		!s.same(grant) || s.Epoch != grant.Epoch {
		return errors.New("unproven export handoff")
	}
	return nil
}
