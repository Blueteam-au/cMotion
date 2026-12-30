package plan

import (
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	standardEBS = "ebs.csi.aws.com"
	autoEBS     = "ebs.csi.eks.amazonaws.com"
	maxEBSBytes = 4 << 20
)

var (
	volumeID   = regexp.MustCompile("^vol-([0-9a-f]{8}|[0-9a-f]{17})$")
	instanceID = regexp.MustCompile("^i-([0-9a-f]{8}|[0-9a-f]{17})$")
)

func isEBS(driver string) bool { return driver == standardEBS || driver == autoEBS }

// The two provisioners have separate control planes, but a second PV
// naming the same EC2 disk under either driver is still a possible writer.
// Include legacy in-tree AWS volume references in the alias audit.
func sameDisk(pv persistentVolume, driver, handle string) bool {
	if other := pv.Spec.CSI; other != nil && other.VolumeHandle == handle &&
		(other.Driver == driver || isEBS(other.Driver) && isEBS(driver)) {
		return true
	}
	if ref := pv.Spec.AWSElasticBlockStore; ref != nil && isEBS(driver) && volumeID.MatchString(handle) {
		return ref.VolumeID == handle || strings.HasSuffix(ref.VolumeID, "/"+handle)
	}
	return false
}

// EBSEvidence retains a private projection of a supplied DescribeVolumes
// response. The planner has no credentials or provider API client.
type EBSEvidence struct{ volumes map[string]ebsVolume }

type ebsVolume struct {
	Size                                          int64
	VolumeID, AvailabilityZone, State, OutpostArn string
	MultiAttachEnabled                            *bool
	Operator                                      *struct{ Managed *bool }
	Attachments                                   []struct {
		InstanceID, VolumeID, State, AssociatedResource, InstanceOwningService string
		DeleteOnTermination                                                    *bool
	}
}

// ReadEBSEvidence accepts the AWS CLI JSON response, including any optional
// fields. Never include provider identifiers, raw input or tags in errors.
func ReadEBSEvidence(r io.Reader) (*EBSEvidence, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxEBSBytes+1))
	var reply struct {
		NextToken string
		Volumes   []ebsVolume
	}
	if err != nil || len(data) > maxEBSBytes || !utf8.Valid(data) || json.Unmarshal(data, &reply) != nil ||
		reply.NextToken != "" || len(reply.Volumes) == 0 {
		return nil, errors.New("expected a complete nonempty EC2 DescribeVolumes JSON response up to 4 MiB")
	}
	e := &EBSEvidence{volumes: make(map[string]ebsVolume, len(reply.Volumes))}
	for _, v := range reply.Volumes {
		if _, exists := e.volumes[v.VolumeID]; exists || !volumeID.MatchString(v.VolumeID) {
			return nil, errors.New("missing, invalid or duplicate EBS volume identity")
		}
		e.volumes[v.VolumeID] = v
	}
	return e, nil
}

// EBSComparison summarizes independent observations only. It never
// authorizes detachment, proves release or removes the normal CSI blockers.
type EBSComparison struct {
	CapacityMatches  bool `json:"capacityMatches"`
	Found            bool `json:"found"`
	WorkerIDsMatch   bool `json:"workerIDsMatch"`
	ZoneMatches      bool `json:"zoneMatches"`
	SingleAttachment bool `json:"singleAttachment"`
	SourceMatches    bool `json:"sourceMatches"`
}

func (i inventory) ebsWorker(name string) string {
	n := i.nodes[name]
	z := zone(n)
	if z == "" {
		return ""
	}
	var id string
	for _, reg := range i.registrations {
		if reg.Metadata.Name != name || reg.Metadata.UID == "" || reg.Metadata.DeletionTimestamp != "" {
			continue
		}
		for _, d := range reg.Spec.Drivers {
			if d.Name != standardEBS {
				continue
			}
			if id != "" || !instanceID.MatchString(d.NodeID) || n.Spec.ProviderID != "aws:///"+z+"/"+d.NodeID {
				return ""
			}
			id = d.NodeID
		}
	}
	return id
}

func (i inventory) compareEBS(source, handle string, r *VolumePlan) {
	v, found := i.EBS.volumes[handle]
	c := &EBSComparison{Found: found}
	r.EBS = c
	if !found {
		r.block("missing EC2 volume observation")
		return
	}
	if r.Driver != standardEBS {
		r.block("EKS Auto Mode has a separate volume controller and is outside the EBS comparison")
		return
	}
	// EC2 reports GiB. Compare by division after checking exact divisibility,
	// avoiding multiplication of an untrusted size.
	c.CapacityMatches = r.ClaimState != nil && v.Size > 0 && r.ClaimState.VolumeBytes%(1<<30) == 0 && r.ClaimState.VolumeBytes/(1<<30) == v.Size
	if !c.CapacityMatches {
		r.block("EC2 size is missing or differs from PV capacity")
	}
	from, to := i.ebsWorker(source), i.ebsWorker(i.To)
	c.WorkerIDsMatch = from != "" && to != "" && from != to
	if !c.WorkerIDsMatch {
		r.block("EBS CSI node identities must agree with distinct zonal EC2 worker provider IDs")
	}
	c.ZoneMatches = v.AvailabilityZone != "" && v.AvailabilityZone == zone(i.nodes[source]) && v.AvailabilityZone == zone(i.nodes[i.To])
	if !c.ZoneMatches {
		r.block("EC2 volume and both workers must agree on an availability zone")
	}
	if v.OutpostArn != "" || v.Operator != nil && (v.Operator.Managed == nil || *v.Operator.Managed) {
		r.block("managed or Outpost EBS volume needs a separate provider check")
	}
	c.SingleAttachment = v.State == "in-use" && v.MultiAttachEnabled != nil && !*v.MultiAttachEnabled && len(v.Attachments) == 1
	if !c.SingleAttachment {
		r.block("require an in-use EC2 volume with Multi-Attach disabled and one attachment")
		return
	}
	a := v.Attachments[0]
	c.SourceMatches = a.State == "attached" && a.VolumeID == handle && from != "" && a.InstanceID == from &&
		a.AssociatedResource == "" && a.InstanceOwningService == "" && r.AttachRequired != nil && *r.AttachRequired &&
		len(r.Attachments) == 1 && r.Attachments[0].Healthy
	if !c.SourceMatches {
		r.block("EC2 attachment must match the source instance, PV and Kubernetes attachment")
	}
	if a.DeleteOnTermination == nil || *a.DeleteOnTermination {
		r.block("verify EBS retention and disable deletion on instance termination before maintenance")
	}
}

func (i inventory) checkEBSScope(r *Report) error {
	seen := make(map[string]bool)
	for _, p := range r.Pods {
		for _, v := range p.Volumes {
			if v.EBS != nil && v.EBS.Found {
				seen[i.volumes[v.Volume.Name].Spec.CSI.VolumeHandle] = true
			}
		}
	}
	if len(seen) == 0 || len(seen) != len(i.EBS.volumes) {
		return errors.New("EBS evidence outside the selected workload or eligible claim set")
	}
	r.Requirements = append(r.Requirements, "recheck account, region, instance and volume ownership with the provider at cutover, supplied EBS records cannot prove freshness or release")
	return nil
}
