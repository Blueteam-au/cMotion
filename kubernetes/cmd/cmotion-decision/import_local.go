package main

import (
	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

// Both claims and the initial active directory predate installation of
// the restore handler. Only the current owner can advance the active root.
type importedLocal struct {
	RetainClaim              bool `json:",omitempty"`
	Node, Root, PrefixSHA256 string
	FD, Offset               int64
	Active, Standby          localBinding
}

func (d importedLocal) pvName(node string) string {
	if d.RetainClaim {
		return localproof.Catalog
	}
	return "cmotion-" + node
}

func (s state) validImportedLocal() bool {
	o, p := s.Origin, s.PodPreview
	d := o.Local
	if s.Kind != "Pod" || s.App != "solo" || s.Storage != "local" || s.Source.Container != "catalog" ||
		s.restartPolicy() != "Never" || s.Group != nil || s.GuardedRestore || s.DirectTCP || s.SupervisedRelay ||
		s.ServiceIsolation || s.DirtyPages || s.MountScope == nil || s.ClaimState == nil || s.Profile.LocalPV != d.pvName(s.Source.Node) ||
		!s.DirectCRI || !s.LayoutAudited || !txID.MatchString(o.Layout) || o.ResidentBytes != 0 ||
		o.Single != (importedController{}) || o.Template != (templateBinding{}) || o.HTTP != (httpWitness{}) ||
		o.ControllerUID != "" || o.ParentUID != "" || p == nil || p.RestartPolicy != "Never" || p.Replica == nil ||
		!txID.MatchString(d.Root) || d.FD < 3 || d.Offset != int64(localproof.CatalogOffset) || !txID.MatchString(d.PrefixSHA256) {
		return false
	}
	if (p.LocalAffinity != nil) != d.RetainClaim || (d.Active == d.Standby) != d.RetainClaim {
		return false
	}
	if a := p.LocalAffinity; a != nil && (!a.Valid() || a.Node != s.Source.Node || a.Volume != d.Active.PV ||
		a.Claim != d.Active.Claim || a.Version != p.Replica[0].Volume.Version || p.Replica[0] != p.Replica[1] ||
		p.Source.Namespace != "motion-runtime" || s.Target != "worker-a" && s.Target != "worker-b") {
		return false
	}
	refs := s.localBindings()
	if refs == nil || s.Source.Node == s.Target || d.Node != s.Source.Node && d.Node != s.Target ||
		refs[d.Node] != d.Active || s.Source.UID == o.UID && (s.Source.Node != d.Node || s.LocalRoot != d.Root) {
		return false
	}
	for n, worker := range []string{s.Source.Node, s.Target} {
		v, link := p.Replica[n], refs[worker]
		name := d.pvName(worker)
		if worker != d.Node && link != d.Standby ||
			v.Claim.Kind != "PersistentVolumeClaim" || v.Claim.Namespace != p.Source.Namespace ||
			v.Claim.Name != name || v.Claim.UID != link.Claim || v.Claim.Version == "" ||
			v.Volume.Kind != "PersistentVolume" || v.Volume.Namespace != "" ||
			v.Volume.Name != name || v.Volume.UID != link.PV || v.Volume.Version == "" ||
			s.MountScope.Volumes[worker] != (volumeIdentity{name, link.PV, link.Claim}) {
			return false
		}
	}
	return true
}

// Pin each acknowledged boundary to a worker-checked catalog and log.
// Both live passes must append data before the final frozen receipt.
func (s state) importedExtent(n int) bool {
	if !s.validImportedLocal() || n < 0 || n > 2 || n >= len(s.DiskCopies) || n >= len(s.Rounds) {
		return false
	}
	d, layer := s.DiskCopies[n].Receipt, s.Rounds[n]
	point := layer.TrafficBefore
	if n == 2 {
		point = s.Held
		if s.Before.Offset != int64(d.End.Size()) || !s.residentMatches(s.Before) {
			return false
		}
	} else if layer.TrafficAfter.Count <= point.Count || !token.MatchString(layer.TrafficAfter.Chain) {
		return false
	}
	seed := localproof.AOFSeed{PrefixSHA256: s.Origin.Local.PrefixSHA256, ResidentSHA256: s.Origin.ResidentSHA256}
	if d.End.Seed != seed || d.End.Count != point.Count || d.End.Chain != point.Chain || !token.MatchString(point.Chain) ||
		d.End.Size() == 0 || d.Tree.Files[1].Size != d.End.Size() || d.Tree.Files[0].Size != 0 ||
		d.Tree.Files[2].Size <= 0 || d.Tree.Files[2].Size > 24<<20 || d.Bytes <= 0 {
		return false
	}
	if n == 0 {
		return d.Bytes == d.End.Size()+d.Tree.Files[2].Size
	}
	prior := s.DiskCopies[n-1].Receipt
	return prior.End.Seed == seed && point.Count >= s.Rounds[n-1].TrafficAfter.Count &&
		d.Bytes == d.End.Size()-prior.End.Size()
}
