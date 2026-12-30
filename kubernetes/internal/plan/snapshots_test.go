package plan

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const (
	snapList   = "volumesnapshots." + snapshotGroup
	snapClass  = "volumesnapshotclasses." + snapshotGroup
	snapObject = "volumesnapshotcontents." + snapshotGroup + " saved-content"
	date       = `"creationTimestamp":"2024-01-01T00:00:00Z","resourceVersion":"7"`
)

func snapshotCluster() cluster {
	c := withCSI()
	enrich := func(raw string) string { return strings.Replace(raw, `"metadata":{`, `"metadata":{`+date+",", 1) }
	c["persistentvolumeclaims"] = enrich(c["persistentvolumeclaims"])
	pv := enrich(c["persistentvolumes disk"])
	pv = strings.Replace(pv, `"csi":`, `"capacity":{"storage":"1Gi"},"csi":`, 1)
	c["persistentvolumes"] = `{"items":[` + pv + `]}`
	c[snapClass] = `{"items":[{"metadata":{"uid":"sc-1","name":"backup",` + date + `},"driver":"disk.csi","deletionPolicy":"Retain","parameters":{"secret":"private-parameter"}}]}`
	c[snapList] = `{"items":[{"metadata":{"uid":"snap-1","name":"saved","namespace":"app",` + date + `},
    "spec":{"source":{"persistentVolumeClaimName":"data"},"volumeSnapshotClassName":"backup"},
    "status":{"boundVolumeSnapshotContentName":"saved-content","readyToUse":true,"creationTime":"2024-01-01T00:00:01Z","restoreSize":"100Mi"}}]}`
	c[snapObject] = `{"metadata":{"uid":"content-1","name":"saved-content",` + date + `},
    "spec":{"volumeSnapshotRef":{"uid":"snap-1","name":"saved","namespace":"app","apiVersion":"snapshot.storage.k8s.io/v1","kind":"VolumeSnapshot"},
     "driver":"disk.csi","sourceVolumeMode":"Filesystem","source":{"volumeHandle":"dont-print"},
     "volumeSnapshotClassName":"backup","deletionPolicy":"Retain"},
    "status":{"readyToUse":true,"snapshotHandle":"private-snap-id","creationTime":1704067201555555555,"restoreSize":104857600}}`
	return c
}

func addDerivative(c cluster, name, kind, origin string) {
	from := `{"kind":"` + kind + `","name":"` + origin + `"`
	if kind == "VolumeSnapshot" {
		from += `,"apiGroup":"snapshot.storage.k8s.io"`
	}
	from += "}"
	extra := `{"metadata":{"namespace":"app","name":"` + name + `","uid":"pvc-` + name + `",` + date + `},
        "spec":{"volumeName":"disk-` + name + `","volumeMode":"Filesystem","accessModes":["ReadWriteOncePod"],
        "resources":{"requests":{"storage":"1Gi"}},"dataSource":` + from + `,"dataSourceRef":` + from + `},"status":{"phase":"Bound"}}`
	k := "persistentvolumeclaims"
	c[k] = strings.TrimSuffix(c[k], "]}") + "," + extra + "]}"
	k = "persistentvolumes"
	c[k] = strings.TrimSuffix(c[k], "]}") + `,{"metadata":{"name":"disk-` + name + `","uid":"pv-` + name + `",` + date + `},
        "spec":{"volumeMode":"Filesystem","capacity":{"storage":"1Gi"},"accessModes":["ReadWriteOncePod"],
        "csi":{"driver":"disk.csi","volumeHandle":"private-` + name + `"},
        "claimRef":{"name":"` + name + `","namespace":"app","uid":"pvc-` + name + `"}},"status":{"phase":"Bound"}}]}`
}

func auditOptions() Options {
	return Options{Namespace: "app", Resource: "pod/db-0", To: "b", AuditSnapshots: true}
}
func checkedSnapshot(t *testing.T, c cluster) VolumePlan {
	t.Helper()
	report, err := Inspect(context.Background(), c, auditOptions())
	if err != nil || report.Executable || !report.SnapshotsAudited || len(report.Pods) != 1 || len(report.Pods[0].Volumes) != 1 {
		t.Fatal(report, err)
	}
	raw, _ := json.Marshal(report)
	if strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "dont-print") {
		t.Fatal("leaked provider, parameter or error")
	}
	v := report.Pods[0].Volumes[0]
	if !v.AliasesAudited || v.SnapshotAudit == nil || len(v.Blockers) < 1 {
		t.Fatal("audit or fence missing", v)
	}
	return v
}

func TestSnapshotAndCopies(t *testing.T) {
	c := snapshotCluster()
	addDerivative(c, "restored", "VolumeSnapshot", "saved")
	addDerivative(c, "cloned", "PersistentVolumeClaim", "data")
	v := checkedSnapshot(t, c)
	a := v.SnapshotAudit
	if len(v.Blockers) != 1 || len(a.Snapshots) != 1 || len(a.Copies) != 2 || a.Unverified != 0 {
		t.Fatal(v.Blockers, a)
	}
	s := a.Snapshots[0]
	if !s.LinksMatch || !s.Ready || s.DeletionPolicy != "Retain" || s.RestoreBytes != 104857600 ||
		s.CreatedAt != "2024-01-01T00:00:01.555555555Z" || s.Class.UID != "sc-1" || s.Content.UID != "content-1" {
		t.Fatal(s)
	}
	if a.Copies[0].Source.UID != "c" || a.Copies[1].Source.UID != "snap-1" ||
		a.Copies[0].Volume.UID != "pv-cloned" || !a.Copies[0].LinksMatch || !a.Copies[1].LinksMatch {
		t.Fatal(a.Copies)
	}
	// Narrow class discovery still needs no snapshot or content permissions.
	delete(c, snapList)
	delete(c, snapObject)
	if report := inspect(t, c, "pod/db-0"); report.SnapshotsAudited || report.Pods[0].Volumes[0].SnapshotAudit != nil {
		t.Fatal(report)
	}
}

func TestSnapshotRefusals(t *testing.T) {
	for _, tc := range []struct{ key, old, new string }{
		{snapObject, "snap-1", "old-uid"}, {snapObject, `"namespace":"app"`, `"namespace":"peer"`},
		{snapObject, "dont-print", "private-replaced"}, {snapObject, "Filesystem", "Block"}, {snapObject, "disk.csi", "other.csi"},
		{snapObject, "private-snap-id", ""}, {snapObject, "Retain", "Delete"}, {snapObject, "104857600", "-1"},
		{snapObject, `"volumeHandle":`, `"snapshotHandle":"private-static","volumeHandle":`},
		{snapObject, "1704067201555555555", "1704067199000000000"},
		{snapList, "00:00:01Z", "00:00:02Z"}, {snapList, "100Mi", "1Gi"}, {snapList, `"readyToUse":true`, `"readyToUse":false`},
		{snapList, `"saved-content"`, `""`}, {snapObject, `"readyToUse":true`, `"error":{"message":"private-error"},"readyToUse":true`},
		{snapClass, "disk.csi", "other.csi"}, {snapClass, "Retain", "Unknown"}, {snapClass, "00:00:00Z", "00:01:00Z"},
		{"persistentvolumeclaims", "00:00:00Z", "00:01:00Z"}, {"persistentvolumes", "00:00:00Z", "00:01:00Z"},
		{snapObject, `"resourceVersion":"7"`, `"deletionTimestamp":"now"`},
	} {
		c := snapshotCluster()
		addDerivative(c, "restored", "VolumeSnapshot", "saved")
		c[tc.key] = strings.Replace(c[tc.key], tc.old, tc.new, 1)
		v := checkedSnapshot(t, c)
		a := v.SnapshotAudit
		if a.Snapshots[0].LinksMatch || a.Copies[0].LinksMatch || a.Unverified != 2 || len(v.Blockers) < 2 {
			t.Fatal(tc, a)
		}
		if tc.new == "old-uid" && a.Snapshots[0].Content != nil {
			t.Fatal("reported foreign content")
		}
	}
}

func TestSnapshotAndCopyAliases(t *testing.T) {
	c := snapshotCluster()
	addDerivative(c, "clone", "PersistentVolumeClaim", "data")
	for _, tc := range []struct{ k, old, new string }{
		{"persistentvolumes", "private-clone", "dont-print"},
		{"persistentvolumes", `"uid":"pvc-clone"`, `"uid":"another"`},
		{"persistentvolumeclaims", `"storage":"1Gi"`, `"storage":"1Mi"`},
		{"persistentvolumeclaims", `"dataSourceRef":{"kind":"PersistentVolumeClaim"`, `"dataSourceRef":{"kind":"Other"`},
	} {
		was := c[tc.k]
		c[tc.k] = strings.Replace(was, tc.old, tc.new, 1)
		a := checkedSnapshot(t, c).SnapshotAudit
		if a.Unverified != 1 || a.Copies[0].LinksMatch {
			t.Fatal(tc, a)
		}
		c[tc.k] = was
	}
	second := strings.TrimSuffix(strings.TrimPrefix(c[snapList], `{"items":[`), "]}")
	second = strings.NewReplacer("saved-content", "second-content", "snap-1", "snap-2", `"saved"`, `"second"`).Replace(second)
	c[snapList] = strings.TrimSuffix(c[snapList], "]}") + "," + second + "]}"
	c["volumesnapshotcontents."+snapshotGroup+" second-content"] = strings.NewReplacer("saved-content", "second-content", "snap-1", "snap-2", `"saved"`, `"second"`, "content-1", "content-2").Replace(c[snapObject])
	if a := checkedSnapshot(t, c).SnapshotAudit; a.Unverified != 2 || len(a.Snapshots) != 2 {
		t.Fatal("reused snapshot handle", a)
	}
}

func TestSnapshotReadScope(t *testing.T) {
	for _, key := range []string{snapClass, snapList, snapObject, "persistentvolumes"} {
		c := snapshotCluster()
		delete(c, key)
		if _, err := Inspect(context.Background(), c, auditOptions()); !errors.Is(err, errForbidden) {
			t.Fatal(key, err)
		}
	}
	c := snapshotCluster()
	c[snapList] = strings.Replace(c[snapList], `"namespace":"app"`, `"namespace":"unrelated"`, 1)
	delete(c, snapObject)
	if audit := checkedSnapshot(t, c).SnapshotAudit; len(audit.Snapshots) != 0 || len(audit.Copies) != 0 {
		t.Fatal(audit)
	}
	c[snapList] = `{"metadata":{"continue":"unfinished"},"items":[]}`
	if _, err := Inspect(context.Background(), c, auditOptions()); err == nil {
		t.Fatal("partial inventory")
	}
	if r, err := Inspect(context.Background(), base(), auditOptions()); err != nil || r.SnapshotsAudited {
		t.Fatal("unnecessary reads", r, err)
	}
}
