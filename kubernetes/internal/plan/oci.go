package plan

import (
	"path"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

type OCIPlan struct {
	ocistatus.Facts
	ImageMatch   bool `json:"imageMatch"`
	AccountMatch bool `json:"accountMatch"`
	QoSMatch     bool `json:"qosMatch"`
	VolumeMatch  bool `json:"volumeMatch"`
}

func account(p pod, c container) (*int64, *int64) {
	user, group := c.SecurityContext.RunAsUser, c.SecurityContext.RunAsGroup
	if user == nil {
		user = p.Spec.SecurityContext.RunAsUser
	}
	if group == nil {
		group = p.Spec.SecurityContext.RunAsGroup
	}
	return user, group
}

func (row *PodPlan) checkImagePins() {
	for _, c := range row.Containers {
		if c.Role != "init" && !c.Pinned && !(c.CRI == "match" && c.OCI != nil && c.OCI.ImageMatch && c.OCI.ImageSource == "tag") {
			row.block("image must be pinned by digest")
		}
	}
}

func (i inventory) compareOCI(p pod, row *PodPlan, out *ContainerPlan, r cristatus.Receipt) {
	spec := p.Spec.Containers
	if out.Role == "sidecar" {
		spec = p.Spec.InitContainers
	}
	index := slices.IndexFunc(spec, func(c container) bool { return c.Name == out.Name })
	if index < 0 {
		row.block("OCI container is absent from the spec")
		return
	}
	c := spec[index]
	o := r.OCI
	uid, gid := account(p, c)
	profile := &OCIPlan{Facts: o.Facts,
		ImageMatch:   o.ImageSource != "unverified" && o.ImageKey == ocistatus.ImageKey(c.Image) && o.ImageSource == ocistatus.ImageSource(c.Image, r.Image),
		AccountMatch: uid != nil && gid != nil && o.AccountKey == ocistatus.AccountKey(*uid, *gid),
		QoSMatch:     o.CgroupDriver != "unknown" && o.QoS == row.QoSClass,
		VolumeMatch:  i.volumeMatch(p, c, o),
	}
	out.OCI = profile
	if !profile.ImageMatch {
		row.block("stored OCI image differs from the requested image or running digest")
	}
	if !profile.AccountMatch {
		row.block("OCI primary account differs from the Pod or is unspecified")
	}
	if !profile.QoSMatch {
		row.block("OCI cgroup is unrecognized or differs from Pod QoS")
	}
	if !o.SandboxLayout {
		row.block("OCI namespaces differ from the private container and shared sandbox layout")
	}
	if !o.NonRoot || !o.ReadOnlyRoot || !o.NoNewPrivileges || !o.NoCapabilities || o.Terminal || o.Hooks || o.Devices || o.IDMappings {
		row.block("stored OCI security, hooks, terminal or device configuration is unsupported")
	}
	if !profile.VolumeMatch || o.SystemMounts != 6 || o.SandboxMounts != 5 || o.OtherMounts != 0 {
		row.block("unrecognized, missing or conflicting OCI mounts")
	}
}

func (i inventory) volumeMatch(p pod, c container, o ocistatus.Receipt) bool {
	if len(c.VolumeMounts) != o.VolumeMounts || o.OtherMounts != 0 {
		return false
	}
	volumes := map[string]volume{}
	for _, v := range p.Spec.Volumes {
		if _, dup := volumes[v.Name]; dup || v.Name == "" {
			return false
		}
		volumes[v.Name] = v
	}
	var expected []ocistatus.VolumeMount
	for _, m := range c.VolumeMounts {
		if m.SubPath != "" || m.SubPathExpr != "" || !path.IsAbs(m.MountPath) || path.Clean(m.MountPath) != m.MountPath ||
			m.MountPropagation != "" && m.MountPropagation != "None" {
			return false
		}
		v := volumes[m.Name]
		x := ocistatus.VolumeMount{Name: m.Name, Destination: m.MountPath, ReadOnly: m.ReadOnly}
		switch {
		case v.ConfigMap != nil:
			x.Kind, x.ReadOnly = "configmap", true
		case v.Projected != nil:
			x.Kind, x.ReadOnly = "projected", true
		case v.Secret != nil:
			x.Kind, x.ReadOnly = "secret", true
		case v.DownwardAPI != nil:
			x.Kind, x.ReadOnly = "downward-api", true
		case v.EmptyDir != nil:
			x.Kind = "empty-dir"
		case v.PersistentVolumeClaim != nil:
			ref := v.PersistentVolumeClaim
			for _, claim := range i.claims {
				if claim.Metadata.Namespace != p.Metadata.Namespace || claim.Metadata.Name != ref.ClaimName {
					continue
				}
				pv := i.volumes[claim.Spec.VolumeName]
				if x.Kind != "" || !boundVolume(claim, pv) {
					return false
				}
				x.Name, x.ReadOnly = pv.Metadata.Name, x.ReadOnly || ref.ReadOnly
				switch {
				case pv.Spec.CSI != nil:
					x.Kind, x.ReadOnly = "csi", x.ReadOnly || pv.Spec.CSI.ReadOnly
				case pv.Spec.Local != nil:
					x.Kind = "local-volume"
				case pv.Spec.NFS != nil:
					x.Kind = "nfs"
				default:
					return false
				}
			}
		}
		if x.Kind == "" {
			return false
		}
		expected = append(expected, x)
	}
	return o.MountKey == ocistatus.MountKey(expected)
}
