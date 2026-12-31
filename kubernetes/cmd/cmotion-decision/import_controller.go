package main

import (
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
)

// Observed before installation in the single-replica controller experiment.
// Retain the original storage identity across new Pod UIDs and grants.
// No server address, raw handle, Pod environment or volume data is recorded.
type importedController struct {
	Revision, BudgetUID         string
	Config                      configuration
	HeadlessUID, Backend, Epoch string           `json:",omitempty"`
	Binding                     csifence.Binding `json:",omitzero"`
	Disk                        importedDisk     `json:",omitzero"`
	Stats                       statsIdentity    `json:",omitzero"`
}

func (s state) validSingleController() bool {
	p, c := s.Origin.Single, s.Control
	if c == nil || s.Sibling != nil || s.Origin.Layout == "" || s.OriginalPolicy != nil ||
		s.Profile.LocalPV != "" || s.Profile.SystemdCgroup || s.SourceRuntime.SystemdCgroup ||
		s.OriginalConfig == nil || *s.OriginalConfig != p.Config || !s.validConfig() ||
		c.Revision == "" || c.Revision != p.Revision || c.BudgetUID == "" || c.BudgetUID != p.BudgetUID ||
		s.DirtyPages || s.Kind == "Pod" {
		return false
	}
	route, ok := s.binding(s.SourceRoutes, s.Source.UID)
	if !ok || route == nil || p.HeadlessUID != route.Headless.UID {
		return false
	}
	if s.Kind == "Deployment" {
		return s.App == "web" && c.Slot == "" && !s.Profile.CSI && s.Storage == "none" &&
			s.MountScope == nil && s.ShareSource == nil && p == (importedController{Revision: c.Revision, BudgetUID: c.BudgetUID, Config: *s.OriginalConfig})
	}
	if s.Kind != "StatefulSet" || s.App != "store" || c.Slot != "0" || s.Source.Name != "store-0" ||
		s.Origin.Hostname != "store-0" || p.HeadlessUID == "" || !s.Profile.CSI || s.ClaimState == nil ||
		!stableClaim(s.Storage, s.ClaimState) || s.MountScope == nil {
		return false
	}
	if s.Storage == "csi" {
		return s.validImportedDisk(p)
	}
	share := s.ShareSource
	if s.Storage != "nfs" || p.Disk != (importedDisk{}) || share == nil ||
		p.Binding.Driver != statsDriver || p.Binding != share.Binding || p.Backend != share.Backend ||
		!txID.MatchString(p.Epoch) || !txID.MatchString(p.Backend) ||
		s.MountScope.Stats == nil || *s.MountScope.Stats != p.Stats ||
		!txID.MatchString(p.Stats.Volume) || !txID.MatchString(p.Stats.Version) {
		return false
	}
	// The first and any rolled-back attempts must still see the original
	// service instance. Later moves have the prior committed grant instead.
	if (s.Source.UID == s.Origin.UID) != (p.Epoch == share.Epoch) {
		return false
	}
	return share.Published(p.Binding, s.Source.Node, s.Target, s.Source.UID) == nil
}

// The first guest attachment is observed while both controllers still
// run without a RuntimeClass. The immutable owner keeps this reference
// when subsequent transactions begin on the other worker.
type importedDisk struct {
	AttachmentUID, WorkerA, WorkerB, Version string
}

func (s state) validImportedDisk(p importedController) bool {
	d := p.Disk
	obs := s.CSISource
	if obs == nil || s.ShareSource != nil || p.Backend != "" || p.Epoch != "" || p.Stats != (statsIdentity{}) ||
		d.Version != csistatus.Version("0.1.0") || d.AttachmentUID == "" || d.WorkerA == "" || d.WorkerB == "" ||
		d.WorkerA == d.WorkerB || !guestMedium(p.Binding) || s.MountScope.Stats != nil ||
		s.MountScope.StageKey != p.Binding.StageKey || obs.Registrations["worker-a"] != d.WorkerA ||
		obs.Registrations["worker-b"] != d.WorkerB || obs.Published(p.Binding, s.Source.Node, s.Target, s.Source.UID) != nil {
		return false
	}
	v := volumeIdentity{nativejob.DiskVolume, p.Binding.VolumeUID, p.Binding.ClaimUID}
	if s.MountScope.Volumes["worker-a"] != v || s.MountScope.Volumes["worker-b"] != v {
		return false
	}
	first := s.Source.UID == s.Origin.UID
	return (obs.Attachments[0].UID == d.AttachmentUID) == first &&
		(obs.Provider.Generation == 1) == first && obs.Provider.Generation%2 == 1
}
