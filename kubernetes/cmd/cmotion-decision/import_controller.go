package main

import (
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
)

// Observed before installation in the single-replica controller experiment.
// Retain the original export identity across new Pod UIDs and server epochs.
// No server address, raw handle, Pod environment or volume data is recorded.
type importedController struct {
	Revision, BudgetUID         string
	Config                      configuration
	HeadlessUID, Backend, Epoch string           `json:",omitempty"`
	Binding                     csifence.Binding `json:",omitzero"`
	Stats                       statsIdentity    `json:",omitzero"`
}

func (s state) validSingleController() bool {
	p, c := s.Origin.Single, s.Control
	if c == nil || s.Sibling != nil || s.Origin.Layout == "" || s.OriginalPolicy != nil ||
		s.Profile.LocalPV != "" || s.Profile.SystemdCgroup || s.SourceRuntime.SystemdCgroup ||
		s.OriginalConfig == nil || *s.OriginalConfig != p.Config || !s.validConfig() ||
		c.Revision == "" || c.Revision != p.Revision || c.BudgetUID == "" || c.BudgetUID != p.BudgetUID ||
		s.SupervisedRelay || s.DirtyPages || s.Kind == "Pod" {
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
	share := s.ShareSource
	if s.Kind != "StatefulSet" || s.App != "store" || c.Slot != "0" || s.Source.Name != "store-0" ||
		s.Origin.Hostname != "store-0" || p.HeadlessUID == "" || s.Storage != "nfs" || !s.Profile.CSI ||
		s.ClaimState == nil || !stableClaim(s.Storage, s.ClaimState) || share == nil ||
		p.Binding.Driver != statsDriver || p.Binding != share.Binding || p.Backend != share.Backend ||
		!txID.MatchString(p.Epoch) || !txID.MatchString(p.Backend) || s.MountScope == nil ||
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
