package plan

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

const snapshotGroup = "snapshot.storage.k8s.io"

// These projections never carry Secret references, class parameters,
// backend errors, tags or the contents of a volume into a report.
type volumeSnapshot struct {
	Metadata meta
	Spec     struct {
		VolumeSnapshotClassName string
		Source                  struct{ PersistentVolumeClaimName, VolumeSnapshotContentName string }
	}
	Status struct {
		BoundVolumeSnapshotContentName, CreationTime, RestoreSize, VolumeGroupSnapshotName string
		ReadyToUse                                                                         bool
		Error                                                                              *struct{}
	}
}

type snapshotContent struct {
	Metadata meta
	Spec     struct {
		VolumeSnapshotRef                                                 struct{ Kind, APIVersion, Name, Namespace, UID string }
		Driver, VolumeSnapshotClassName, SourceVolumeMode, DeletionPolicy string
		Source                                                            struct{ VolumeHandle, SnapshotHandle string }
	}
	Status struct {
		CreationTime, RestoreSize                 int64
		SnapshotHandle, VolumeGroupSnapshotHandle string
		ReadyToUse                                bool
		Error                                     *struct{}
	}
}

type copySource struct{ Kind, Name, Namespace, APIGroup string }

type snapshotIndex struct {
	byClaim    map[string][]volumeSnapshot
	contents   map[string]snapshotContent
	handles    map[[2]string]int
	references map[string]int
	classes    map[string]snapshotClass
}

// SnapshotAudit describes current API links only. An API object that names
// a PVC does not carry its historical UID or prove that a writer was stopped.
type SnapshotAudit struct {
	Snapshots  []SnapshotBinding `json:"snapshots"`
	Copies     []CopyBinding     `json:"copies"`
	Unverified int               `json:"unverified"`
}

type SnapshotBinding struct {
	Snapshot       Identity  `json:"snapshot"`
	Content        *Identity `json:"content,omitempty"`
	Class          *Identity `json:"class,omitempty"`
	DeletionPolicy string    `json:"deletionPolicy,omitempty"`
	RestoreBytes   int64     `json:"restoreBytes,omitempty"`
	CreatedAt      string    `json:"createdAt,omitempty"`
	Ready          bool      `json:"ready"`
	LinksMatch     bool      `json:"linksMatch"`
	Problems       []string  `json:"problems,omitempty"`
}

type CopyBinding struct {
	ClaimState *ClaimState `json:"claimState,omitempty"`
	Claim      Identity    `json:"claim"`
	Volume     *Identity   `json:"volume,omitempty"`
	Source     Identity    `json:"source"`
	LinksMatch bool        `json:"linksMatch"`
	Problems   []string    `json:"problems,omitempty"`
}

func (i *inventory) readSnapshots(ctx context.Context, k reader, needed map[string]bool) error {
	var observed []volumeSnapshot
	if err := list(ctx, k, i.AllNamespaces, "volumesnapshots."+snapshotGroup, &observed); err != nil {
		return err
	}
	idx := &snapshotIndex{byClaim: map[string][]volumeSnapshot{}, contents: map[string]snapshotContent{},
		handles: map[[2]string]int{}, references: map[string]int{}, classes: map[string]snapshotClass{}}
	invalid := errors.New("ambiguous snapshot or volume inventory")
	for _, sc := range i.snapshots {
		if _, ok := idx.classes[sc.Metadata.Name]; ok {
			return invalid
		}
		idx.classes[sc.Metadata.Name] = sc
	}
	sources := map[string]bool{}
	names := map[string]bool{}
	ids := map[string]bool{}
	for _, c := range i.claims {
		key := c.Metadata.Namespace + "/" + c.Metadata.Name
		if names[key] || ids[c.Metadata.UID] {
			return invalid
		}
		if c.Metadata.UID != "" {
			ids[c.Metadata.UID] = true
		}
		names[key] = true
		if needed[key] && i.volumes[c.Spec.VolumeName].Spec.CSI != nil {
			sources[key] = true
		}
	}
	names = map[string]bool{}
	// Fetch named contents for selected CSI sources only. A namespaced
	// snapshot list must not trigger a cluster-wide snapshot content list.
	for _, snap := range observed {
		ns := snap.Metadata.Namespace
		key := ns + "/" + snap.Spec.Source.PersistentVolumeClaimName
		if !sources[key] {
			continue
		}
		unique := ns + "/" + snap.Metadata.Name
		if names[unique] || ids[snap.Metadata.UID] || !validName(snap.Metadata.Name) {
			return invalid
		}
		if snap.Metadata.UID != "" {
			ids[snap.Metadata.UID] = true
		}
		names[unique] = true
		idx.byClaim[key] = append(idx.byClaim[key], snap)
		name := snap.Status.BoundVolumeSnapshotContentName
		if name == "" {
			continue
		}
		idx.references[name]++
		if _, ok := idx.contents[name]; ok {
			continue
		}
		var c snapshotContent
		if err := get(ctx, k, "volumesnapshotcontents."+snapshotGroup, name, &c); err != nil {
			return err
		}
		if c.Metadata.Name != name || c.Metadata.Namespace != "" || ids[c.Metadata.UID] {
			return invalid
		}
		if c.Metadata.UID != "" {
			ids[c.Metadata.UID] = true
		}
		idx.contents[name] = c
		idx.handles[[2]string{c.Spec.Driver, c.Status.SnapshotHandle}]++
	}
	i.backups = idx
	return nil
}

func storageBytes(value string) int64 {
	q, ok := quantity(value)
	if !ok || !q.IsInt() || !q.Num().IsInt64() || q.Sign() <= 0 {
		return 0
	}
	return q.Num().Int64()
}

func liveStorageObject(m meta) bool {
	return validName(m.Name) && m.UID != "" && m.ResourceVersion != "" && m.DeletionTimestamp == ""
}

func notOlder(m meta, parents ...meta) bool {
	created, err := time.Parse(time.RFC3339Nano, m.CreationTimestamp)
	if err != nil {
		return false
	}
	for _, p := range parents {
		prior, err := time.Parse(time.RFC3339Nano, p.CreationTimestamp)
		if err != nil || created.Before(prior) {
			return false
		}
	}
	return true
}

func (idx *snapshotIndex) binding(s volumeSnapshot, c claim, pv persistentVolume) SnapshotBinding {
	v := SnapshotBinding{Snapshot: ref("VolumeSnapshot", s.Metadata)}
	problem := func(why string) { v.Problems = append(v.Problems, why) }
	class := idx.classes[s.Spec.VolumeSnapshotClassName]
	source := pv.Spec.CSI
	if !liveStorageObject(c.Metadata) || !liveStorageObject(pv.Metadata) || !liveStorageObject(s.Metadata) || !notOlder(s.Metadata, c.Metadata, pv.Metadata) ||
		s.Spec.Source.VolumeSnapshotContentName != "" || s.Status.VolumeGroupSnapshotName != "" {
		problem("unverified dynamic snapshot or source lifetime")
	}
	if !liveStorageObject(class.Metadata) || class.Metadata.Namespace != "" || class.Driver != source.Driver || !notOlder(s.Metadata, class.Metadata) ||
		class.DeletionPolicy != "Retain" && class.DeletionPolicy != "Delete" {
		problem("missing, changed or incompatible snapshot class")
	} else {
		id := ref("VolumeSnapshotClass", class.Metadata)
		v.Class = &id
		v.DeletionPolicy = class.DeletionPolicy
	}
	name := s.Status.BoundVolumeSnapshotContentName
	item, ok := idx.contents[name]
	r := item.Spec.VolumeSnapshotRef
	if !ok || !liveStorageObject(item.Metadata) || idx.references[name] != 1 || r.Name != s.Metadata.Name || r.Namespace != s.Metadata.Namespace ||
		r.UID != s.Metadata.UID || r.Kind != "" && r.Kind != "VolumeSnapshot" ||
		r.APIVersion != "" && r.APIVersion != snapshotGroup+"/v1" || !notOlder(item.Metadata, s.Metadata) {
		problem("missing or inconsistent bidirectional content binding")
		return v
	}
	id := ref("VolumeSnapshotContent", item.Metadata)
	v.Content = &id
	spec, st := item.Spec, item.Status
	if spec.Driver != source.Driver || source.Driver == "" || source.VolumeHandle == "" ||
		spec.Source.VolumeHandle != source.VolumeHandle || spec.Source.SnapshotHandle != "" ||
		spec.VolumeSnapshotClassName != s.Spec.VolumeSnapshotClassName || spec.DeletionPolicy != v.DeletionPolicy ||
		spec.SourceVolumeMode != "Filesystem" || st.VolumeGroupSnapshotHandle != "" {
		problem("content driver, source, mode, class or retention policy differs")
	}
	if st.SnapshotHandle == "" || idx.handles[[2]string{spec.Driver, st.SnapshotHandle}] != 1 {
		problem("missing or reused snapshot handle among selected contents")
	}
	v.Ready = s.Status.ReadyToUse && st.ReadyToUse && st.Error == nil && s.Status.Error == nil
	if !v.Ready {
		problem("snapshot and content must both be ready without errors")
	}
	if size := storageBytes(s.Status.RestoreSize); size == 0 || size != st.RestoreSize {
		problem("missing or inconsistent restore size")
	} else {
		v.RestoreBytes = size
	}
	// SnapshotContent represents nanoseconds. The controller mirrors this
	// into metav1.Time, which can be serialized at whole-second precision.
	created, err := time.Parse(time.RFC3339Nano, s.Status.CreationTime)
	requested, requestErr := time.Parse(time.RFC3339Nano, s.Metadata.CreationTimestamp)
	actual := time.Unix(0, st.CreationTime)
	if err != nil || requestErr != nil || st.CreationTime <= 0 || created.Unix() != actual.Unix() ||
		created.Nanosecond() != 0 && !created.Equal(actual) || actual.Before(requested) {
		problem("missing or inconsistent snapshot creation time")
	} else {
		v.CreatedAt = actual.UTC().Format(time.RFC3339Nano)
	}
	v.LinksMatch = len(v.Problems) == 0
	return v
}

func (i inventory) auditSnapshots(c claim, pv persistentVolume, v *VolumePlan) {
	audit := &SnapshotAudit{Snapshots: []SnapshotBinding{}, Copies: []CopyBinding{}}
	v.SnapshotAudit = audit
	targets := map[copySource]copyOrigin{
		{Name: c.Metadata.Name, Kind: "PersistentVolumeClaim"}: {v.Claim, c.Metadata, v.ClaimState.VolumeBytes, v.ClaimState.Settled()},
	}
	for _, s := range i.backups.byClaim[c.Metadata.Namespace+"/"+c.Metadata.Name] {
		result := i.backups.binding(s, c, pv)
		if !v.ClaimState.Settled() {
			result.LinksMatch = false
			result.Problems = append(result.Problems, "source claim not settled")
		}
		if !result.LinksMatch {
			audit.Unverified++
		}
		audit.Snapshots = append(audit.Snapshots, result)
		key := copySource{Name: s.Metadata.Name, Kind: "VolumeSnapshot", APIGroup: snapshotGroup}
		targets[key] = copyOrigin{result.Snapshot, s.Metadata, result.RestoreBytes, result.LinksMatch}
	}
	for _, next := range i.claims {
		if next.Metadata.Namespace != c.Metadata.Namespace {
			continue
		}
		origin, ok := targets[flatten(next.Spec.DataSource)]
		if !ok {
			origin, ok = targets[flatten(next.Spec.DataSourceRef)]
		}
		if !ok {
			continue
		}
		copy := i.copyBinding(c, pv, next, origin)
		if !copy.LinksMatch {
			audit.Unverified++
		}
		audit.Copies = append(audit.Copies, copy)
	}
	slices.SortFunc(audit.Snapshots, func(a, b SnapshotBinding) int { return strings.Compare(a.Snapshot.Name, b.Snapshot.Name) })
	slices.SortFunc(audit.Copies, func(a, b CopyBinding) int { return strings.Compare(a.Claim.Name, b.Claim.Name) })
	if audit.Unverified > 0 {
		v.block("inconsistent or incomplete CSI snapshot or copy metadata")
	}
}

type copyOrigin struct {
	id      Identity
	meta    meta
	minimum int64
	linked  bool
}

func flatten(source *copySource) copySource {
	if source == nil {
		return copySource{}
	}
	return *source
}

func (i inventory) copyBinding(original claim, source persistentVolume, c claim, origin copyOrigin) CopyBinding {
	out := CopyBinding{Claim: ref("PersistentVolumeClaim", c.Metadata), Source: origin.id}
	problem := func(why string) { out.Problems = append(out.Problems, why) }
	a, b := c.Spec.DataSource, c.Spec.DataSourceRef
	if a != nil && b != nil && *a != *b || !origin.linked || !liveStorageObject(original.Metadata) || !liveStorageObject(source.Metadata) ||
		!notOlder(c.Metadata, original.Metadata, source.Metadata, origin.meta) {
		problem("changed data source, source lifetime or unverified snapshot")
	}
	pv := i.volumes[c.Spec.VolumeName]
	if !boundVolume(c, pv) || !liveStorageObject(c.Metadata) || !liveStorageObject(pv.Metadata) || c.Metadata.UID == original.Metadata.UID ||
		pv.Metadata.UID == source.Metadata.UID || !notOlder(pv.Metadata, c.Metadata) {
		problem("missing, reused or inconsistent copy binding")
		return out
	}
	id := ref("PersistentVolume", pv.Metadata)
	out.Volume = &id
	driver := pv.Spec.CSI
	if driver == nil || driver.Driver == "" || driver.Driver != source.Spec.CSI.Driver || source.Spec.CSI.VolumeHandle == "" ||
		driver.VolumeHandle == "" || driver.ReadOnly || c.Spec.VolumeMode != "Filesystem" || pv.Spec.VolumeMode != "Filesystem" ||
		len(c.Spec.AccessModes) != 1 || !slices.Contains(pv.Spec.AccessModes, c.Spec.AccessModes[0]) {
		problem("copy driver or filesystem is unverified")
	} else {
		var alias VolumePlan
		i.auditAliases(pv, "", &alias)
		if len(alias.Aliases) != 0 {
			problem("copy aliases another PV")
		}
		if alias.PathAudit != nil && (alias.PathAudit.Unresolved > 0 || len(alias.PathAudit.InlinePods) > 0) {
			problem("copy backing path is ambiguous or overlaps an inline volume")
		}
	}
	out.ClaimState = claimState(c, pv)
	for _, why := range out.ClaimState.problems() {
		problem(why)
	}
	requested := out.ClaimState.RequestedBytes
	if origin.minimum == 0 || requested < origin.minimum || out.ClaimState.VolumeBytes < requested {
		problem("missing or insufficient restore or clone capacity")
	}
	out.LinksMatch = len(out.Problems) == 0
	return out
}
