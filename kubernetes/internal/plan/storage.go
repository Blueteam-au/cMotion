package plan

import (
	"context"
	"errors"
	"slices"
)

type claim struct {
	Metadata meta
	Spec     struct {
		VolumeName, StorageClassName, VolumeMode string
		VolumeAttributesClassName                *string
		DataSource, DataSourceRef                *copySource
		Resources                                struct{ Requests map[string]string }
		AccessModes                              []string
	}
	Status struct {
		Phase                                                   string
		AccessModes                                             []string
		Capacity, AllocatedResources, AllocatedResourceStatuses map[string]string
		Conditions                                              []condition
		ResizeStatus                                            *string
		CurrentVolumeAttributesClassName                        *string
		ModifyVolumeStatus                                      *struct{}
		HealthStatus                                            *struct{ HealthConditions []struct{ Status string } }
	}
}
type persistentVolume struct {
	Metadata meta
	Spec     struct {
		PersistentVolumeReclaimPolicy string
		MountOptions                  []string
		Capacity                      map[string]string
		ClaimRef                      struct{ Name, Namespace, UID string }
		AccessModes                   []string
		VolumeMode, StorageClassName  string
		VolumeAttributesClassName     *string
		NodeAffinity                  struct{ Required *terms }
		Local, HostPath               *hostSource
		NFS                           *nfsSource
		AWSElasticBlockStore          *struct{ VolumeID string }
		CSI                           *struct {
			Driver, VolumeHandle string
			VolumeAttributes     map[string]string
			ReadOnly             bool
		}
	}
	Status struct{ Phase string }
}
type driver struct {
	Metadata meta
	Spec     struct {
		AttachRequired       *bool
		VolumeLifecycleModes []string
	}
}
type registration struct {
	Metadata meta
	Spec     struct {
		Drivers []struct {
			Name, NodeID string
			TopologyKeys []string
			Allocatable  struct{ Count *int64 }
		}
	}
}
type attachment struct {
	Metadata meta
	Spec     struct {
		NodeName, Attacher string
		Source             struct{ PersistentVolumeName string }
	}
	Status struct {
		Attached                 bool
		AttachError, DetachError any
	}
}
type snapshotClass struct {
	Metadata               meta
	Driver, DeletionPolicy string
}
type storage struct {
	claims        []claim
	volumes       map[string]persistentVolume
	drivers       []driver
	registrations []registration
	attachments   []attachment
	snapshots     []snapshotClass
	backups       *snapshotIndex
}

type Attachment struct {
	Identity
	Node     string `json:"node"`
	Attached bool   `json:"attached"`
	Healthy  bool   `json:"healthy"`
}

// A plan always retains the provider-specific fence requirement. The
// isolated evacuation coordinator rejects any additional blocker.
const (
	LocalFence   = "requires a distinct destination PV, consistent final delta and verified writer transfer"
	SharedFence  = "shared mount needs a backend-enforced exclusive writer fence"
	ReleaseFence = "require source unpublish and verified provider release before destination access"
)

type VolumePlan struct {
	ClaimState      *ClaimState       `json:"claimState,omitempty"`
	CSI             *CSIAudit         `json:"csi,omitempty"`
	PathAudit       *PathAudit        `json:"pathAudit,omitempty"`
	SnapshotAudit   *SnapshotAudit    `json:"snapshotAudit,omitempty"`
	Mounts          *PublicationAudit `json:"mounts,omitempty"`
	EBS             *EBSComparison    `json:"ebs,omitempty"`
	DriverIdentity  *Identity         `json:"driverIdentity,omitempty"`
	AliasesAudited  bool              `json:"aliasesAudited"`
	Aliases         []Identity        `json:"aliases,omitempty"`
	StorageClass    string            `json:"storageClass,omitempty"`
	Registrations   []Identity        `json:"registrations,omitempty"`
	Claim           Identity          `json:"claim"`
	Volume          Identity          `json:"volume"`
	Strategy        string            `json:"strategy"`
	AccessModes     []string          `json:"accessModes"`
	Driver          string            `json:"driver,omitempty"`
	AttachRequired  *bool             `json:"attachRequired,omitempty"`
	Attachments     []Attachment      `json:"attachments,omitempty"`
	OtherConsumers  []Identity        `json:"otherConsumers,omitempty"`
	SnapshotClasses []string          `json:"snapshotClasses,omitempty"`
	Blockers        []string          `json:"blockers"`
}

func (v *VolumePlan) block(s string) { v.Blockers = append(v.Blockers, s) }

func (i *inventory) readStorage(ctx context.Context, k reader, selected []pod) error {
	if i.nodeAudit() {
		// An empty Pod list can still leave a disk on the source worker.
		if err := list(ctx, k, false, "volumeattachments.storage.k8s.io", &i.attachments); err != nil {
			return err
		}
	}
	needed := map[string]bool{}
	for _, p := range selected {
		for _, v := range p.Spec.Volumes {
			if pvc := v.PersistentVolumeClaim; pvc != nil {
				needed[p.Metadata.Namespace+"/"+pvc.ClaimName] = true
			}
		}
	}
	if len(needed) == 0 {
		return nil
	}
	if err := list(ctx, k, i.AllNamespaces, "persistentvolumeclaims", &i.claims); err != nil {
		return err
	}
	i.volumes = map[string]persistentVolume{}
	if i.AuditVolumes {
		var all []persistentVolume
		if err := list(ctx, k, false, "persistentvolumes", &all); err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, pv := range all {
			if _, dup := i.volumes[pv.Metadata.Name]; dup || pv.Metadata.Name == "" || seen[pv.Metadata.UID] {
				return errors.New("ambiguous persistent volume inventory")
			}
			if pv.Metadata.UID != "" {
				seen[pv.Metadata.UID] = true
			}
			i.volumes[pv.Metadata.Name] = pv
		}
	}
	csi := false
	for _, c := range i.claims {
		if !needed[c.Metadata.Namespace+"/"+c.Metadata.Name] || c.Spec.VolumeName == "" {
			continue
		}
		pv, ok := i.volumes[c.Spec.VolumeName]
		if !ok && !i.AuditVolumes {
			if err := get(ctx, k, "persistentvolumes", c.Spec.VolumeName, &pv); err != nil {
				return err
			}
			i.volumes[c.Spec.VolumeName] = pv
		}
		csi = csi || pv.Spec.CSI != nil
	}
	if !csi {
		return nil
	}
	if err := list(ctx, k, false, "csidrivers.storage.k8s.io", &i.drivers); err != nil {
		return err
	}
	if err := list(ctx, k, false, "csinodes.storage.k8s.io", &i.registrations); err != nil {
		return err
	}
	if !i.nodeAudit() {
		if err := list(ctx, k, false, "volumeattachments.storage.k8s.io", &i.attachments); err != nil {
			return err
		}
	}
	if i.Snapshots {
		if err := list(ctx, k, false, "volumesnapshotclasses.snapshot.storage.k8s.io", &i.snapshots); err != nil {
			return err
		}
		if i.AuditSnapshots {
			return i.readSnapshots(ctx, k, needed)
		}
	}
	return nil
}

func boundVolume(c claim, pv persistentVolume) bool {
	b := pv.Spec.ClaimRef
	return c.Metadata.UID != "" && c.Metadata.DeletionTimestamp == "" && c.Status.Phase == "Bound" &&
		pv.Metadata.UID != "" && pv.Metadata.DeletionTimestamp == "" && pv.Status.Phase == "Bound" &&
		c.Spec.VolumeName != "" && c.Spec.VolumeName == pv.Metadata.Name && b.UID == c.Metadata.UID &&
		b.Name == c.Metadata.Name && b.Namespace == c.Metadata.Namespace && c.Spec.StorageClassName == pv.Spec.StorageClassName
}

func (i inventory) volume(p pod, v volume) VolumePlan {
	name, ns := v.PersistentVolumeClaim.ClaimName, p.Metadata.Namespace
	r := VolumePlan{Claim: Identity{Kind: "PersistentVolumeClaim", Name: name, Namespace: ns}, Strategy: "unsupported"}
	var c claim
	for _, x := range i.claims {
		if x.Metadata.Namespace == ns && x.Metadata.Name == name {
			c = x
			r.Claim = ref("PersistentVolumeClaim", c.Metadata)
			break
		}
	}
	for _, other := range i.pods {
		if ns != other.Metadata.Namespace || other.Metadata.UID != "" && other.Metadata.UID == p.Metadata.UID {
			continue
		}
		// A final phase may precede unpublish and finalizer cleanup.
		terminal := other.Status.Phase == "Succeeded" || other.Status.Phase == "Failed"
		if terminal && other.Metadata.UID != "" && other.Metadata.DeletionTimestamp == "" && len(other.Metadata.Finalizers) == 0 {
			continue
		}
		for _, m := range other.Spec.Volumes {
			if m.PersistentVolumeClaim != nil && m.PersistentVolumeClaim.ClaimName == name {
				r.OtherConsumers = append(r.OtherConsumers, ref("Pod", other.Metadata))
				break
			}
		}
	}
	if len(r.OtherConsumers) != 0 {
		r.block("other live, pending or terminating claim consumers")
	}
	pv := i.volumes[c.Spec.VolumeName]
	r.Volume = ref("PersistentVolume", pv.Metadata)
	if !boundVolume(c, pv) {
		r.block("missing, deleting or inconsistent PVC/PV binding")
		return r
	}
	r.StorageClass = c.Spec.StorageClassName
	r.ClaimState = claimState(c, pv)
	for _, why := range r.ClaimState.problems() {
		r.block(why)
	}
	r.AccessModes = c.Spec.AccessModes
	if c.Spec.VolumeMode != "Filesystem" || pv.Spec.VolumeMode != "Filesystem" || len(r.AccessModes) != 1 || !slices.Contains(pv.Spec.AccessModes, r.AccessModes[0]) {
		r.block("requires a single confirmed filesystem access mode")
		return r
	}
	if v.PersistentVolumeClaim.ReadOnly {
		r.block("read-only claim reference requires separate mount validation")
	}
	mode := r.AccessModes[0]
	if pv.Spec.Local != nil {
		i.auditAliases(pv, p.Spec.NodeName, &r)
		r.Strategy = "local-replication"
		if pv.Spec.NodeAffinity.Required == nil || !accepts(pv.Spec.NodeAffinity.Required, i.nodes[p.Spec.NodeName]) {
			r.block("local PV source topology is unverified")
		}
		r.block(LocalFence)
		return r
	}
	if !accepts(pv.Spec.NodeAffinity.Required, i.nodes[p.Spec.NodeName]) || !accepts(pv.Spec.NodeAffinity.Required, i.nodes[i.To]) {
		r.block("PV node affinity excludes a worker")
	}
	if pv.Spec.CSI != nil {
		r.Driver = pv.Spec.CSI.Driver
		switch r.Driver {
		case standardEBS, autoEBS:
			// A generic PV may accidentally omit zone affinity. Same-zone
			// placement remains necessary for reusing the actual EBS disk.
			from, to := zone(i.nodes[p.Spec.NodeName]), zone(i.nodes[i.To])
			if from == "" || to == "" || from != to {
				r.block("EBS reuse requires workers in the same verified availability zone")
			}
			if mode == "ReadWriteMany" {
				r.block("EBS multi-attach needs a separately qualified filesystem and writer protocol")
			}
		}
		if pv.Spec.CSI.ReadOnly {
			r.block("read-only CSI volume")
		}
		i.csi(p, pv, &r)
		if i.backups != nil {
			i.auditSnapshots(c, pv, &r)
		}
		if i.EBS != nil && isEBS(r.Driver) {
			i.compareEBS(p.Spec.NodeName, pv.Spec.CSI.VolumeHandle, &r)
		}
	} else if pv.Spec.NFS != nil {
		r.Driver = "in-tree NFS"
		i.auditAliases(pv, p.Spec.NodeName, &r)
	} else {
		r.block("unqualified storage provider")
		return r
	}
	switch mode {
	case "ReadWriteMany":
		r.Strategy = "shared-reuse"
		r.block(SharedFence)
	case "ReadWriteOnce", "ReadWriteOncePod":
		r.Strategy = "unpublish-republish"
		if r.AttachRequired != nil && *r.AttachRequired {
			r.Strategy = "detach-reattach"
		}
		r.block(ReleaseFence)
		if mode == "ReadWriteOncePod" && pv.Spec.CSI == nil {
			r.block("ReadWriteOncePod requires CSI")
		}
	default:
		r.block("unsupported access mode")
	}
	return r
}

func (i inventory) csi(p pod, pv persistentVolume, r *VolumePlan) {
	if r.Driver == "" || pv.Spec.CSI.VolumeHandle == "" {
		r.block("missing CSI driver or volume handle")
	}
	i.auditAliases(pv, p.Spec.NodeName, r)
	for _, d := range i.drivers {
		if d.Metadata.Name != r.Driver || d.Metadata.UID == "" || d.Metadata.DeletionTimestamp != "" {
			continue
		}
		required := d.Spec.AttachRequired == nil || *d.Spec.AttachRequired
		id := ref("CSIDriver", d.Metadata)
		r.DriverIdentity = &id
		r.AttachRequired = &required
		if len(d.Spec.VolumeLifecycleModes) > 0 && !slices.Contains(d.Spec.VolumeLifecycleModes, "Persistent") {
			r.block("CSI driver lacks persistent volume mode")
		}
	}
	if r.AttachRequired == nil {
		r.block("missing CSIDriver registration")
	}
	var sourceID string
	for _, n := range []string{p.Spec.NodeName, i.To} {
		registered := false
		for _, reg := range i.registrations {
			if reg.Metadata.Name != n || reg.Metadata.UID == "" || reg.Metadata.DeletionTimestamp != "" {
				continue
			}
			for _, d := range reg.Spec.Drivers {
				if d.Name != r.Driver || d.NodeID == "" {
					continue
				}
				if registered {
					r.block("duplicate CSI node registration on " + n)
				}
				registered = true
				if n == p.Spec.NodeName {
					sourceID = d.NodeID
				} else if sourceID == d.NodeID {
					r.block("workers share a CSI node identity")
				}
				r.Registrations = append(r.Registrations, ref("CSINode", reg.Metadata))
				for _, key := range d.TopologyKeys {
					if _, ok := i.nodes[n].Metadata.Labels[key]; !ok {
						r.block("missing CSI topology key on " + n)
					}
				}
			}
		}
		if !registered {
			r.block("CSI driver unavailable on " + n)
		}
	}
	for _, a := range i.attachments {
		if a.Spec.Source.PersistentVolumeName != pv.Metadata.Name {
			continue
		}
		healthy := a.Spec.NodeName == p.Spec.NodeName && a.Spec.Attacher == r.Driver && a.Status.Attached &&
			a.Metadata.UID != "" && a.Metadata.DeletionTimestamp == "" && a.Status.AttachError == nil && a.Status.DetachError == nil
		r.Attachments = append(r.Attachments, Attachment{ref("VolumeAttachment", a.Metadata), a.Spec.NodeName, a.Status.Attached, healthy})
		if !healthy {
			r.block("foreign, pending or unhealthy VolumeAttachment")
		}
	}
	if r.AttachRequired != nil && (*r.AttachRequired && len(r.Attachments) != 1 || !*r.AttachRequired && len(r.Attachments) != 0) {
		r.block("unexpected VolumeAttachment count")
	}
	for _, sc := range i.snapshots {
		if sc.Driver == r.Driver && sc.Metadata.DeletionTimestamp == "" {
			r.SnapshotClasses = append(r.SnapshotClasses, sc.Metadata.Name)
		}
	}
	slices.Sort(r.SnapshotClasses)
}

func zone(n node) string {
	var zone string
	for _, key := range []string{"topology.kubernetes.io/zone", "topology.ebs.csi.aws.com/zone", "failure-domain.beta.kubernetes.io/zone"} {
		if z := n.Metadata.Labels[key]; z != "" {
			if zone != "" && z != zone {
				return ""
			}
			zone = z
		}
	}
	return zone
}

// DriverCapacity compares unique PV names visible to this inventory with
// CSINode allocatable.count. Reservations, inline volumes, provider aliases
// and Pods outside a namespace-scoped plan still require scheduler checks.
type DriverCapacity struct {
	Driver   string `json:"driver"`
	Limit    int64  `json:"limit"`
	Visible  int    `json:"visibleVolumes"`
	Incoming int    `json:"incomingVolumes"`
	Exceeds  bool   `json:"exceedsLimit"`
}

func (i inventory) driverCapacity(r *Report) {
	for _, reg := range i.registrations {
		if reg.Metadata.Name != i.To {
			continue
		}
		for _, d := range reg.Spec.Drivers {
			if d.Allocatable.Count == nil {
				continue
			}
			resident, incoming := map[string]bool{}, map[string]bool{}
			for _, a := range i.attachments {
				if a.Spec.Attacher == d.Name && a.Spec.NodeName == i.To && a.Spec.Source.PersistentVolumeName != "" {
					resident[a.Spec.Source.PersistentVolumeName] = true
				}
			}
			for _, p := range i.pods {
				if p.Spec.NodeName != i.To || p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" {
					continue
				}
				for _, v := range p.Spec.Volumes {
					if v.PersistentVolumeClaim == nil {
						continue
					}
					for _, c := range i.claims {
						if c.Metadata.Namespace != p.Metadata.Namespace || c.Metadata.Name != v.PersistentVolumeClaim.ClaimName {
							continue
						}
						pv := i.volumes[c.Spec.VolumeName]
						if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == d.Name {
							resident[pv.Metadata.Name] = true
						}
					}
				}
			}
			selected := false
			for _, pod := range r.Pods {
				if pod.From == i.To {
					continue
				}
				for _, v := range pod.Volumes {
					if v.Driver == d.Name && v.Volume.Name != "" {
						selected = true
						if !resident[v.Volume.Name] {
							incoming[v.Volume.Name] = true
						}
					}
				}
			}
			if !selected {
				continue
			}
			exceeds := int64(len(resident)+len(incoming)) > *d.Allocatable.Count
			r.DriverCapacity = append(r.DriverCapacity, DriverCapacity{d.Name, *d.Allocatable.Count, len(resident), len(incoming), exceeds})
			if exceeds {
				r.Blockers = append(r.Blockers, "visible and incoming volumes exceed CSI driver limit: "+d.Name)
			}
		}
	}
}
