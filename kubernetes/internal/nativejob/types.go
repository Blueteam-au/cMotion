// Package nativejob implements the opt-in NativeMigration resource used
// only by the isolated K3s lab. Submitting an intent grants no permission
// to freeze, evict, restore or publish. Those decisions stay in the ledger.
package nativejob

import (
	"regexp"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/observation"
)

const (
	Namespace = "motion-runtime"
	Resource  = "nativemigrations.cmotion.blueteam.au"
	Version   = "cmotion.blueteam.au/v1alpha1"
	Kind      = "NativeMigration"
	Marker    = "cmotion.blueteam.au/native-requests"
)

var (
	id         = regexp.MustCompile("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$")
	versionKey = regexp.MustCompile(`^[!-~]{1,128}$`)
	jobName    = regexp.MustCompile("^native-[a-f0-9]{32}$")
)

type Object struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Metadata   kube.Metadata `json:"metadata"`
	Spec       Spec          `json:"spec"`
	Status     *Status       `json:"status,omitempty"`
}

type Ref struct {
	Name string `json:"name"`
	UID  string `json:"uid"`
}

type Subject struct {
	Kind string `json:"kind"`
	Ref
}

type Member struct {
	Ref
	Disk                  DiskScope `json:"disk,omitzero"`
	RetainedClaimVersion  string    `json:"retainedClaimVersion,omitempty"`
	RetainedVolumeVersion string    `json:"retainedVolumeVersion,omitempty"`
	ClaimUID              string    `json:"claimUID,omitempty"`
	VolumeUID             string    `json:"volumeUID,omitempty"`
	TargetClaimUID        string    `json:"targetClaimUID,omitempty"`
	TargetVolumeUID       string    `json:"targetVolumeUID,omitempty"`
}

type Spec struct {
	Action          string   `json:"action"`
	NamespaceUID    string   `json:"namespaceUID"`
	RuntimeClassUID string   `json:"runtimeClassUID"`
	Subject         Subject  `json:"subject"`
	Source          Ref      `json:"source"`
	Destination     Ref      `json:"destination"`
	IncludeVolumes  bool     `json:"includeVolumes"`
	Members         []Member `json:"members"`
}

type Status struct {
	Generation int64    `json:"observedGeneration"`
	Phase      string   `json:"phase"`
	Completed  int      `json:"completed"`
	Verified   bool     `json:"continuityVerified"`
	Clear      bool     `json:"evacuationClear"`
	Moves      []Result `json:"moves,omitempty"`
}

type Result struct {
	SourceUID      string `json:"sourceUID"`
	DestinationUID string `json:"destinationUID"`
	HoldMillis     int64  `json:"holdMillis"`
	DurationMillis int64  `json:"durationMillis"`
}

func Worker(name string) bool    { return name == "worker-a" || name == "worker-b" }
func ValidName(name string) bool { return jobName.MatchString(name) }
func (ref Ref) valid() bool      { return observation.Name(ref.Name) && id.MatchString(ref.UID) }

func (s Spec) Member(uid string) (Member, bool) {
	for _, p := range s.Members {
		if p.UID == uid {
			return p, true
		}
	}
	return Member{}, false
}

func (s Spec) RetainsLocalClaim() bool {
	return slices.ContainsFunc(s.Members, func(m Member) bool { return m.RetainedVolumeVersion != "" })
}

func (s Spec) Local() bool {
	for _, m := range s.Members {
		if m.TargetClaimUID != "" || m.RetainedVolumeVersion != "" {
			return true
		}
	}
	return false
}

func (s Spec) Valid() bool {
	if !id.MatchString(s.NamespaceUID) || !id.MatchString(s.RuntimeClassUID) || s.NamespaceUID == s.RuntimeClassUID ||
		!s.Subject.valid() || !s.Source.valid() || !s.Destination.valid() || !Worker(s.Source.Name) || !Worker(s.Destination.Name) ||
		s.Source.Name == s.Destination.Name || s.Source.UID == s.Destination.UID || len(s.Members) < 1 || len(s.Members) > 16 {
		return false
	}
	switch s.Action {
	case "Evacuate":
		if s.Subject.Kind != "Node" || s.Subject.Ref != s.Source {
			return false
		}
	case "Move":
		if len(s.Members) != 1 {
			return false
		}
		switch s.Subject.Kind {
		case "Pod":
			if s.Subject.Ref != s.Members[0].Ref {
				return false
			}
		case "Deployment", "StatefulSet":
			if s.Subject.UID == s.Members[0].UID {
				return false
			}
		default:
			return false
		}
	default:
		return false
	}
	seen := map[string]bool{s.NamespaceUID: true, s.RuntimeClassUID: true, s.Source.UID: true, s.Destination.UID: true}
	if len(seen) != 4 {
		return false
	}
	if s.Action == "Move" {
		if s.IncludeVolumes {
			kind := "StatefulSet"
			if s.Local() {
				kind = "Pod"
			}
			if s.Subject.Kind != kind {
				return false
			}
		}
		if s.Subject.Kind != "Pod" {
			if seen[s.Subject.UID] {
				return false
			}
			seen[s.Subject.UID] = true
		}
	}
	var disk bool
	last := ""
	for _, p := range s.Members {
		if !p.valid() || seen[p.UID] || p.Name <= last {
			return false
		}
		seen[p.UID] = true
		last = p.Name
		if p.Disk != (DiskScope{}) && !p.validDisk(seen) {
			return false
		}
		if p.RetainedClaimVersion != "" || p.RetainedVolumeVersion != "" {
			if !versionKey.MatchString(p.RetainedClaimVersion) || !versionKey.MatchString(p.RetainedVolumeVersion) ||
				p.ClaimUID == "" || p.TargetClaimUID != "" || p.TargetVolumeUID != "" {
				return false
			}
		}
		if p.TargetClaimUID != "" || p.TargetVolumeUID != "" {
			if p.ClaimUID == "" || !id.MatchString(p.TargetClaimUID) || !id.MatchString(p.TargetVolumeUID) ||
				p.TargetClaimUID == p.TargetVolumeUID || seen[p.TargetClaimUID] || seen[p.TargetVolumeUID] {
				return false
			}
			seen[p.TargetClaimUID], seen[p.TargetVolumeUID] = true, true
		}
		if p.ClaimUID != "" || p.VolumeUID != "" {
			// One exclusively fenced, bound volume in this profile.
			if disk || !id.MatchString(p.ClaimUID) || !id.MatchString(p.VolumeUID) ||
				p.ClaimUID == p.VolumeUID || seen[p.ClaimUID] || seen[p.VolumeUID] {
				return false
			}
			disk = true
			seen[p.ClaimUID], seen[p.VolumeUID] = true, true
		}
	}
	return disk == s.IncludeVolumes
}

func (s Spec) Equal(other Spec) bool {
	return s.Action == other.Action && s.NamespaceUID == other.NamespaceUID && s.RuntimeClassUID == other.RuntimeClassUID &&
		s.Subject == other.Subject && s.Source == other.Source && s.Destination == other.Destination &&
		s.IncludeVolumes == other.IncludeVolumes && slices.Equal(s.Members, other.Members)
}

func (s Status) Valid(spec Spec) bool {
	if !spec.Valid() || s.Generation != 1 || s.Completed != len(s.Moves) || s.Completed > len(spec.Members) ||
		s.Verified != (s.Phase == "Committed") || s.Clear != (s.Verified && spec.Action == "Evacuate") {
		return false
	}
	switch s.Phase {
	case "Running", "Refused", "RolledBack":
		if s.Completed != 0 {
			return false
		}
	case "Committed":
		if s.Completed != len(spec.Members) {
			return false
		}
	case "Blocked":
		if s.Completed >= len(spec.Members) {
			return false
		}
	default:
		return false
	}
	old, current := map[string]bool{}, map[string]bool{}
	for _, m := range s.Moves {
		if _, ok := spec.Member(m.SourceUID); !ok || old[m.SourceUID] || !id.MatchString(m.DestinationUID) ||
			current[m.DestinationUID] || m.HoldMillis < 1 || m.DurationMillis < m.HoldMillis {
			return false
		}
		if _, ok := spec.Member(m.DestinationUID); ok {
			return false
		}
		old[m.SourceUID], current[m.DestinationUID] = true, true
	}
	return true
}

func (j Object) Valid() bool {
	m := j.Metadata
	return j.APIVersion == Version && j.Kind == Kind && m.Namespace == Namespace && ValidName(m.Name) &&
		m.Deleted == nil && m.Version != "" && m.Generation == 1 && id.MatchString(m.UID) && j.Spec.Valid() &&
		(j.Status == nil || j.Status.Valid(j.Spec))
}

func (j Object) Same(other Object) bool {
	return j.Valid() && other.Valid() && j.Metadata.UID == other.Metadata.UID && j.Metadata.Name == other.Metadata.Name &&
		j.Spec.Equal(other.Spec)
}
