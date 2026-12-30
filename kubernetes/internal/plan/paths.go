package plan

import (
	"net/netip"
	"path"
	"slices"
	"strings"
	"unicode"
)

// PathAudit compares API declarations only. Neither addresses nor paths
// leave the planner. A clean comparison cannot rule out other aliases
// (DNS, bind mounts, symlinks, multiple exports of the same filesystem).
type PathAudit struct {
	Family     string     `json:"family"`
	Unresolved int        `json:"unresolved"`
	InlinePods []Identity `json:"inlinePods,omitempty"`
}

type hostSource struct{ Path string }
type nfsSource struct{ Server, Path string }

const nfsDriver = "nfs.csi.k8s.io"

// Keep the opaque CSI handle check even if location metadata is absent or
// disagrees. Distinct handles alone do not imply distinct files.
func (i inventory) auditAliases(pv persistentVolume, worker string, result *VolumePlan) {
	result.AliasesAudited = i.AuditVolumes
	var source location
	if i.AuditVolumes {
		source = pvLocation(pv)
		if source.family != "" {
			result.PathAudit = &PathAudit{Family: source.family}
			if source.dir == "" {
				result.PathAudit.Unresolved++
			}
		}
	}
	handleAlias := false
	for _, other := range i.volumes {
		if other.Metadata.Name == pv.Metadata.Name {
			continue
		}
		c := pv.Spec.CSI
		same := c != nil && c.Driver != "" && c.VolumeHandle != "" && sameDisk(other, c.Driver, c.VolumeHandle)
		if same {
			handleAlias = true
		}
		overlap := false
		if source.family != "" && (source.family != "local" || !pinnedElsewhere(other, i.nodes[worker])) {
			overlap = source.overlaps(pvLocation(other), result.PathAudit)
		}
		if same || overlap {
			result.Aliases = append(result.Aliases, ref("PersistentVolume", other.Metadata))
		}
	}
	if len(result.Aliases) > 0 {
		slices.SortFunc(result.Aliases, func(a, b Identity) int { return strings.Compare(a.Name, b.Name) })
		if handleAlias {
			result.block("multiple PVs reference the same CSI volume handle")
		} else {
			result.block("overlapping persistent volume paths")
		}
	}
	if result.PathAudit == nil {
		return
	}
	for _, p := range i.pods {
		if source.family == "local" && p.Spec.NodeName != "" && p.Spec.NodeName != worker {
			continue
		}
		match := false
		for _, v := range p.Spec.Volumes {
			if source.overlaps(inlineLocation(v.HostPath, v.NFS), result.PathAudit) {
				match = true
			}
		}
		if match {
			result.PathAudit.InlinePods = append(result.PathAudit.InlinePods, ref("Pod", p.Metadata))
		}
	}
	if result.PathAudit.Unresolved > 0 {
		result.block("unresolved backing path in the storage inventory")
	}
	if len(result.PathAudit.InlinePods) > 0 {
		slices.SortFunc(result.PathAudit.InlinePods, func(a, b Identity) int { return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name) })
		result.block("inline Pod storage overlaps the volume path")
	}
}

// Ignore an identical local path on another worker only when every OR
// term explicitly excludes this worker by name or hostname. An unrelated
// affinity rule or an unscheduled consumer is not evidence of separation.
func pinnedElsewhere(pv persistentVolume, n node) bool {
	terms := pv.Spec.NodeAffinity.Required
	if terms == nil || len(terms.NodeSelectorTerms) == 0 {
		return false
	}
	for _, term := range terms.NodeSelectorTerms {
		if !excludes(term.MatchFields, "metadata.name", n.Metadata.Name) &&
			!excludes(term.MatchExpressions, "kubernetes.io/hostname", n.Metadata.Labels["kubernetes.io/hostname"]) {
			return false
		}
	}
	return true
}

func excludes(rules []requirement, key, value string) bool {
	for _, r := range rules {
		if value != "" && r.Key == key && r.Operator == "In" && len(r.Values) > 0 && !slices.Contains(r.Values, value) {
			return true
		}
	}
	return false
}

type location struct{ family, server, dir string }

func pvLocation(pv persistentVolume) location {
	if c := pv.Spec.CSI; c != nil && c.Driver == nfsDriver {
		// The NFS node plugin uses case-insensitive volume context keys.
		// Dynamic handles may include a UUID unrelated to the mount path.
		fields := make(map[string]string, 3)
		for key, value := range c.VolumeAttributes {
			k := strings.ToLower(key)
			if k != "server" && k != "share" && k != "subdir" {
				continue
			}
			if _, duplicate := fields[k]; duplicate {
				return location{family: "nfs"}
			}
			fields[k] = value
		}
		return nfsLocation(fields["server"], fields["share"], fields["subdir"])
	}
	if pv.Spec.Local != nil {
		return inlineLocation(pv.Spec.Local, nil)
	}
	return inlineLocation(pv.Spec.HostPath, pv.Spec.NFS)
}

func inlineLocation(host *hostSource, nfs *nfsSource) location {
	if host != nil {
		return location{family: "local", dir: literalDirectory(host.Path)}
	}
	if nfs != nil {
		return nfsLocation(nfs.Server, nfs.Path, "")
	}
	return location{}
}

func nfsLocation(server, share, subdir string) location {
	loc := location{family: "nfs"}
	if strings.HasPrefix(server, "[") && strings.HasSuffix(server, "]") {
		server = server[1 : len(server)-1]
	}
	if ip, err := netip.ParseAddr(server); err == nil && ip.Zone() == "" {
		loc.server = ip.Unmap().String()
	} else if name := strings.ToLower(strings.TrimSuffix(server, ".")); validName(name) && strings.Trim(name, "0123456789.") != "" {
		loc.server = name
	}
	if loc.server != "" && path.IsAbs(share) {
		loc.dir = literalDirectory(share + "/" + subdir)
	}
	return loc
}

func literalDirectory(dir string) string {
	if !path.IsAbs(dir) || strings.ContainsAny(dir, "$\\") || strings.IndexFunc(dir, unicode.IsControl) >= 0 ||
		slices.Contains(strings.Split(dir, "/"), "..") {
		return ""
	}
	return path.Clean(dir)
}

func (l location) overlaps(other location, a *PathAudit) bool {
	if other.family != l.family {
		return false
	}
	if other.dir == "" {
		a.Unresolved++
		return false
	}
	if l.dir == "" || l.server != other.server {
		return false
	}
	left, right := strings.TrimSuffix(l.dir, "/")+"/", strings.TrimSuffix(other.dir, "/")+"/"
	return strings.HasPrefix(left, right) || strings.HasPrefix(right, left)
}
