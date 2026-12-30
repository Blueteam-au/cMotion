package plan

// FileInput describes the Pod's references only. The planner never lists
// Secrets or ConfigMaps and cannot infer immutability or mounted content.
type FileInput struct {
	Volume              string `json:"volume"`
	Kind                string `json:"kind"`
	Mounts              int    `json:"mounts"`
	ReadOnlyMounts      int    `json:"readOnlyMounts"`
	Optional            bool   `json:"optional,omitempty"`
	Mapped              bool   `json:"mapped,omitempty"`
	SubPath             bool   `json:"subPath,omitempty"`
	ServiceAccountToken bool   `json:"serviceAccountToken,omitempty"`
}

func describeInput(v volume, p pod) (FileInput, string) {
	r := FileInput{Volume: v.Name}
	var reason string
	switch {
	case v.Secret != nil:
		r.Kind, reason = "Secret", "Secret volume requires a credential rotation contract"
	case v.Projected != nil:
		r.Kind, reason = "Projected", "projected volume requires identity and refresh handling"
		for _, source := range v.Projected.Sources {
			if source.ServiceAccountToken != nil {
				r.ServiceAccountToken = true
				reason = "projected service account token is bound to the source Pod"
			}
		}
	case v.DownwardAPI != nil:
		r.Kind, reason = "DownwardAPI", "downward API files can change with the replacement Pod"
	case v.ConfigMap != nil:
		r.Kind = "ConfigMap"
		r.Optional, r.Mapped = v.ConfigMap.Optional, len(v.ConfigMap.Items) != 0
		reason = "require immutable ConfigMap identity and matching mounted files"
	default:
		return FileInput{}, ""
	}
	for _, list := range [][]container{p.Spec.Containers, p.Spec.InitContainers} {
		for _, c := range list {
			for _, mount := range c.VolumeMounts {
				if mount.Name == v.Name {
					r.Mounts++
					if mount.ReadOnly {
						r.ReadOnlyMounts++
					}
					r.SubPath = r.SubPath || mount.SubPath != "" || mount.SubPathExpr != ""
				}
			}
		}
	}
	if r.Kind == "ConfigMap" && (r.Mounts != 1 || r.ReadOnlyMounts != 1 || r.Optional || r.Mapped || r.SubPath) {
		reason = "unsupported ConfigMap mount or key selection"
	}
	return r, reason
}
