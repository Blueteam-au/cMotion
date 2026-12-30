package plan

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBoundClaimState(t *testing.T) {
	c := withCSI()
	current := func() *ClaimState {
		p := inspect(t, c, "pod/db-0").Pods[0].Volumes[0]
		if !p.ClaimState.Settled() || len(p.Blockers) != 1 || p.Blockers[0] != ReleaseFence {
			t.Fatalf("unexpected claim comparison %+v %v", p.ClaimState, p.Blockers)
		}
		return p.ClaimState
	}
	if s := current(); s.VolumeBytes != 1<<30 || s.Attributes != "none" || s.Health != "unreported" || s.AllocationObserved {
		t.Fatal(s)
	}
	c["persistentvolumeclaims"] = strings.NewReplacer(`"volumeName":`, `"volumeAttributesClassName":"fast","volumeName":`,
		`"phase":"Bound"`, `"phase":"Bound","currentVolumeAttributesClassName":"fast","allocatedResources":{"storage":"1Gi"},"conditions":[{"type":"Resizing","status":"False"}],"healthStatus":{"healthConditions":[{"status":"Healthy"}]}`,
		`"requests":{"storage":"1024Mi"}`, `"requests":{"storage":"512Mi"}`).Replace(c["persistentvolumeclaims"])
	c["persistentvolumes disk"] = strings.Replace(c["persistentvolumes disk"], `"csi":`, `"volumeAttributesClassName":"fast","csi":`, 1)
	if s := current(); s.RequestedBytes != 512<<20 || s.AllocatedBytes != 1<<30 || s.Attributes != "applied" || s.Health != "healthy" {
		t.Fatal(s)
	}
	if !observedModes([]string{"ReadWriteOnce"}, []string{"ReadOnlyMany", "ReadWriteOnce"}, []string{"ReadWriteOnce", "ReadOnlyMany"}) {
		t.Fatal("mode order mattered")
	}
	if observedModes([]string{"ReadWriteOnce"}, []string{"ReadWriteOnce", "ReadWriteOnce"}, []string{"ReadWriteOnce", "ReadWriteOnce"}) {
		t.Fatal("duplicate mode")
	}
	if (*ClaimState)(nil).Settled() || (&ClaimState{}).Settled() {
		t.Fatal("empty claim reported as settled")
	}
}

func TestClaimRefusals(t *testing.T) {
	const pvc, pv = "persistentvolumeclaims", "persistentvolumes disk"
	for _, tc := range []struct{ name, resource, old, change string }{
		{"missing request", pvc, `"requests"`, `"other"`},
		{"expanding", pvc, `"requests":{"storage":"1024Mi"}`, `"requests":{"storage":"2Gi"}`},
		{"mismatch", pvc, `"capacity":{"storage":"1024Mi"}`, `"capacity":{"storage":"2Gi"}`},
		{"PV too large", pv, `"storage":"1Gi"`, `"storage":"100Ei"`},
		{"fractional", pvc, `"storage":"1024Mi"`, `"storage":"1m"`},
		{"allocation pending", pvc, `"phase":`, `"allocatedResources":{"storage":"2Gi"},"phase":`},
		{"bad allocation", pvc, `"phase":`, `"allocatedResources":{"storage":"0"},"phase":`},
		{"node pending", pvc, `"phase":`, `"allocatedResourceStatuses":{"storage":"NodeResizePending"},"phase":`},
		{"failed", pvc, `"phase":`, `"allocatedResourceStatuses":{"storage":"ControllerResizeFailed"},"phase":`},
		{"old status", pvc, `"phase":`, `"resizeStatus":"NodeResizeFailed","phase":`},
		{"resize annotation", pv, `"uid":"pv"`, `"uid":"pv","annotations":{"volume.alpha.kubernetes.io/pre-resize-capacity":""}`},
		{"modify", pvc, `"phase":`, `"modifyVolumeStatus":{"status":"InProgress","targetVolumeAttributesClassName":"private-alternate"},"phase":`},
		{"class", pvc, `"volumeName":`, `"volumeAttributesClassName":"private-new","volumeName":`},
		{"stale class", pv, `"csi":`, `"volumeAttributesClassName":"private-old","csi":`},
		{"condition", pvc, `"phase":`, `"conditions":[{"type":"FileSystemResizePending","status":"True","message":"private-detail"}],"phase":`},
		{"unrecognized condition", pvc, `"phase":`, `"conditions":[{"type":"private-other","status":"Unknown"}],"phase":`},
		{"health", pvc, `"phase":`, `"healthStatus":{"healthConditions":[{"status":"DataLoss","message":"private-detail"},{"status":"Healthy"}]},"phase":`},
		{"mode", pvc, `"storage":"1024Mi"},"accessModes":["ReadWriteOncePod"]`, `"storage":"1024Mi"},"accessModes":["ReadWriteOnce"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := withCSI()
			c[tc.resource] = strings.Replace(c[tc.resource], tc.old, tc.change, 1)
			v := inspect(t, c, "pod/db-0").Pods[0].Volumes[0]
			raw, _ := json.Marshal(v)
			if v.ClaimState == nil || v.ClaimState.Settled() || len(v.Blockers) < 2 || strings.Contains(string(raw), "private-") {
				t.Fatalf("claim not blocked or leaked metadata %+v", v.ClaimState)
			}
		})
	}
}

func TestCopiesNeedSettledClaims(t *testing.T) {
	for _, source := range []bool{false, true} {
		c := snapshotCluster()
		addDerivative(c, "restored", "VolumeSnapshot", "saved")
		addDerivative(c, "cloned", "PersistentVolumeClaim", "data")
		raw := c["persistentvolumeclaims"]
		if source {
			raw = strings.Replace(raw, `"phase":"Bound"`, `"phase":"Bound","modifyVolumeStatus":{"status":"Infeasible"}`, 1)
		} else {
			raw = strings.ReplaceAll(raw, `"capacity":{"storage":"1Gi"}`, `"capacity":{"storage":"512Mi"}`)
		}
		c["persistentvolumeclaims"] = raw
		v := checkedSnapshot(t, c)
		a := v.SnapshotAudit
		if v.ClaimState.Settled() == source || a.Snapshots[0].LinksMatch == source || a.Unverified < 2 || a.Copies[0].LinksMatch || a.Copies[1].LinksMatch {
			t.Fatal("incomplete copy or source accepted", a)
		}
	}
}
