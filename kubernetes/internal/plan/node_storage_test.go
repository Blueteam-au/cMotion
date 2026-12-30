package plan

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func nodeFixture() (cluster, Options) {
	c := withCSI()
	c["nodes a"] = strings.Replace(c["nodes a"], `"status":{`, `"spec":{"unschedulable":true},"status":{`, 1)
	c["persistentvolumes"] = `{"items":[` + c["persistentvolumes disk"] + `]}`
	for _, k := range []string{"pods", "services", "poddisruptionbudgets.policy", "persistentvolumeclaims"} {
		c[k+" --all-namespaces"] = c[k]
	}
	return c, Options{Resource: "node/a", To: "b", AllNamespaces: true, AuditVolumes: true}
}

func TestEmptyNodeWithLeftoverStorage(t *testing.T) {
	c, opts := nodeFixture()
	c["pods --all-namespaces"] = `{"items":[]}`
	const key = "volumeattachments.storage.k8s.io"
	check := func(clear bool) {
		t.Helper()
		r, err := Inspect(context.Background(), c, opts)
		if err != nil || r.Evacuation.Storage == nil || r.Evacuation.InventoryClear != clear ||
			r.Evacuation.Storage.NoReportedVolumes != clear || len(r.Evacuation.Remaining) != 0 {
			t.Fatal(r, err)
		}
	}
	check(false)
	c[key] = strings.Replace(c[key], `"nodeName":"a"`, `"nodeName":"b"`, 1)
	check(true)
	c[key] = `{"items":[{}]}`
	check(false)
	c[key] = `{"items":[]}`
	node := c["nodes a"]
	for _, extra := range []string{`"volumesInUse":["unknown"],`, `"volumesAttached":[{"name":"unknown"}],`} {
		c["nodes a"] = strings.Replace(node, `"status":{`, `"status":{`+extra, 1)
		check(false)
	}
	c["nodes a"] = node
	check(true)
	for _, raw := range []string{"", `{"items":null}`, `{"metadata":{"continue":"page"},"items":[]}`} {
		if raw == "" {
			delete(c, key)
		} else {
			c[key] = raw
		}
		if _, err := Inspect(context.Background(), c, opts); err == nil {
			t.Fatal("accepted missing or partial attachment list")
		}
	}
}

func TestMatchNodeVolumeWithoutDisclosure(t *testing.T) {
	c, opts := nodeFixture()
	const key = "kubernetes.io/csi/disk.csi^dont-print"
	state := `"volumesAttached":[{"name":"` + key + `","devicePath":"private-device"}],"volumesInUse":["` + key + `"],`
	c["nodes a"] = strings.Replace(c["nodes a"], `"status":{`, `"status":{`+state, 1)
	check := func(matched bool) {
		t.Helper()
		r, err := Inspect(context.Background(), c, opts)
		if err != nil || r.Evacuation.InventoryClear {
			t.Fatal(r, err)
		}
		a := r.Evacuation.Storage
		if a.NoReportedVolumes || len(a.Attachments) != 1 || (a.Unmatched == 0) != matched {
			t.Fatal(a)
		}
		v := a.Attachments[0]
		if matched && (v.VolumeUID != "pv" || v.ConsumerUID != "pod" || v.UID != "va" || !v.InUse || !v.Attached || !v.Healthy) {
			t.Fatal(v)
		}
		data, _ := json.Marshal(r)
		for _, secret := range []string{"dont-print", "private-device", "private-error"} {
			if strings.Contains(string(data), secret) {
				t.Fatal("exposed provider detail")
			}
		}
	}
	check(true)
	const va = "volumeattachments.storage.k8s.io"
	for _, change := range [][3]string{
		{"nodes a", key, "foreign"}, {"nodes a", `"volumesInUse":[`, `"volumesInUse":["other",`},
		{va, `"attached":true`, `"attached":true,"detachError":{"message":"private-error"}`},
		{va, `"attacher":"disk.csi"`, `"attacher":"changed"`}, {va, `"uid":"va"`, `"deletionTimestamp":"pending"`},
	} {
		old := c[change[0]]
		c[change[0]] = strings.Replace(old, change[1], change[2], 1)
		check(false)
		c[change[0]] = old
	}
}
