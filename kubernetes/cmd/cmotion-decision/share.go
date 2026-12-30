package main

import (
	"encoding/json"
	"errors"
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func (s state) startShare() error {
	if s.ShareStopped != nil || s.ShareGranted != nil || s.ShareTarget != nil || (s.ShareSource != nil) != (s.Storage == "nfs") {
		return errors.New("unexpected or missing export observation")
	}
	if s.ShareSource == nil {
		return nil
	}
	var b csifence.Binding
	if json.Unmarshal(s.Binding, &b) != nil || b.Driver != "nfs.csi.k8s.io" {
		return errors.New("unqualified export binding")
	}
	return s.ShareSource.Published(b, s.Source.Node, s.Target, s.Source.UID)
}

func (s state) checkShare(n state) error {
	if !reflect.DeepEqual(n.ShareSource, s.ShareSource) ||
		n.Phase != "StorageStopped" && !reflect.DeepEqual(n.ShareStopped, s.ShareStopped) ||
		n.Phase != "ReleasedStorage" && !reflect.DeepEqual(n.ShareGranted, s.ShareGranted) ||
		n.Phase != "Restoring" && !reflect.DeepEqual(n.ShareTarget, s.ShareTarget) {
		return errors.New("export evidence changed outside a verified transition")
	}
	if s.Storage != "nfs" {
		if n.ShareStopped != nil || n.ShareGranted != nil || n.ShareTarget != nil {
			return errors.New("unexpected export evidence")
		}
		return nil
	}
	if n.Phase == "ReleasingStorage" {
		if !n.SourceRetired || n.StorageCandidate == "" || n.StorageCandidate == s.Source.UID {
			return errors.New("export shutdown requires a retired source and a new gated candidate")
		}
	} else if n.StorageCandidate != s.StorageCandidate {
		return errors.New("export reservation changed")
	}
	from, to, pod := s.Source.Node, s.Target, s.StorageCandidate
	switch n.Phase {
	case "StorageStopped":
		return n.ShareStopped.Revoked(s.ShareSource, from, to, pod)
	case "ReleasedStorage":
		return n.ShareGranted.Granted(s.ShareSource, s.ShareStopped, from, to, pod)
	case "Reserved":
		if n.Candidate.UID != pod {
			return errors.New("unexpected export claimant")
		}
	case "Restoring":
		return n.ShareTarget.Republished(s.ShareSource, s.ShareStopped, s.ShareGranted, from, to, pod)
	}
	return nil
}

func distinctStorage(a, b *csifence.Share) bool {
	if a == nil || b == nil {
		return true
	}
	x, y := a.Binding, b.Binding
	return a.Backend != b.Backend && x.FilesystemID != y.FilesystemID && x.ClaimUID != y.ClaimUID && x.VolumeUID != y.VolumeUID &&
		(x.Driver != y.Driver || x.VolumeKey != y.VolumeKey)
}

func (o owner) matchesExport(p plan.PodPlan, to string) bool {
	if o.Storage != "nfs" {
		return o.Share == nil
	}
	if o.Share == nil || len(p.Volumes) != 1 {
		return false
	}
	b := o.Share.Binding
	v := p.Volumes[0]
	return o.Share.Published(b, p.From, to, p.UID) == nil && v.Claim.UID == b.ClaimUID && v.Volume.UID == b.VolumeUID &&
		v.Driver == b.Driver && v.DriverIdentity != nil && v.DriverIdentity.UID == b.DriverUID && len(v.AccessModes) == 1 &&
		v.AccessModes[0] == b.AccessMode && v.AttachRequired != nil && !*v.AttachRequired &&
		len(v.Attachments) == 0 && v.AliasesAudited && len(v.Aliases) == 0 && len(v.OtherConsumers) == 0
}
