package plan

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

const nfsFields = `"volumeAttributes":{"server":"PRIVATE-NFS.example.","share":"/private-export/","subdir":"db"}`

func declaredPaths(source, other, inline string) cluster {
	c := withCSI()
	for k, data := range c {
		c[k] = strings.ReplaceAll(data, "disk.csi", "nfs.csi.k8s.io")
	}
	primary := strings.Replace(c["persistentvolumes disk"], `"csi":{"driver":"nfs.csi.k8s.io","volumeHandle":"dont-print"}`, source, 1)
	delete(c, "persistentvolumes disk")
	c["persistentvolumes"] = `{"items":[` + primary + `,{"metadata":{"name":"peer","uid":"peer-id"},"spec":{` + other + `}}]}`
	if inline != "" {
		c["pods"] = strings.TrimSuffix(c["pods"], "]}") + `,{"metadata":{"name":"holder","namespace":"app","uid":"holder-id"},"spec":{"volumes":[{"name":"v",` + inline + `}]}}]}`
	}
	return c
}

func pathInspection(t *testing.T, c cluster) VolumePlan {
	t.Helper()
	r, err := Inspect(context.Background(), c, Options{Resource: "pod/db-0", Namespace: "app", To: "b", AuditVolumes: true})
	if err != nil || r.Executable {
		t.Fatal(err)
	}
	data, err := json.Marshal(r)
	if err != nil || strings.Contains(strings.ToLower(string(data)), "private-") || strings.Contains(string(data), "dont-print") {
		t.Fatal("leaked volume location or handle")
	}
	v := r.Pods[0].Volumes[0]
	if !v.AliasesAudited || v.PathAudit == nil || len(v.Blockers) == 0 {
		t.Fatal(v)
	}
	return v
}

func TestNFSBackingPaths(t *testing.T) {
	main := `"csi":{"driver":"nfs.csi.k8s.io","volumeHandle":"dont-print",` + nfsFields + `}`
	tree := `"nfs":{"server":"private-nfs.example","path":"/private-export/db/child"}`
	for _, tc := range []struct {
		name, other    string
		alias, missing bool
	}{
		{"same export with different ID", strings.Replace(main, "dont-print", "private-id", 1), true, false},
		{"case and trailing slash", `"csi":{"driver":"nfs.csi.k8s.io","volumeHandle":"private-opaque","volumeAttributes":{"Server":"private-nfs.example","SHARE":"/private-export//db/."}}`, true, false},
		{"in-tree child", tree, true, false},
		{"parent", strings.Replace(tree, "db/child", "", 1), true, false},
		{"root", strings.Replace(tree, "private-export/db/child", "", 1), true, false},
		{"sibling", strings.Replace(tree, "db/child", "db2", 1), false, false},
		{"other server", strings.Replace(tree, "private-nfs", "private-other", 1), false, false},
		{"unknown path", strings.Replace(tree, "db/child", "../db", 1), false, true},
		{"unset attributes", `"csi":{"driver":"nfs.csi.k8s.io","volumeHandle":"private-nfs.example#private-export#db"}`, false, true},
		{"template", strings.Replace(main, "db", "$"+"{pvc.metadata.name}", 1), true, true},
		{"ambiguous case", strings.Replace(main, `"server":`, `"SERVER":"other","server":`, 1), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := pathInspection(t, declaredPaths(main, tc.other, tree))
			if (len(v.Aliases) == 1) != tc.alias || (v.PathAudit.Unresolved > 0) != tc.missing ||
				len(v.PathAudit.InlinePods) != 1 || v.PathAudit.InlinePods[0].UID != "holder-id" ||
				!slices.Contains(v.Blockers, "inline Pod storage overlaps the volume path") {
				t.Fatal(v, v.PathAudit)
			}
		})
	}
	v := pathInspection(t, declaredPaths(tree, main, ""))
	if len(v.Aliases) != 1 || v.Driver != "in-tree NFS" {
		t.Fatal(v)
	}
}

func TestLocalBackingPaths(t *testing.T) {
	local := `"local":{"path":"/private-file/db"}`
	host := `"hostPath":{"path":"/private-file"}`
	other := local + `,"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchFields":[{"key":"metadata.name","operator":"In","values":["b"]}]}]}}`
	for _, tc := range []struct {
		other   string
		aliases int
	}{
		{other, 0}, {strings.Replace(other, `["b"]`, `["a"]`, 1), 1},
		{host, 1}, {strings.Replace(host, "file", "file2", 1), 0}, {local, 1},
	} {
		v := pathInspection(t, declaredPaths(local, tc.other, host))
		if len(v.Aliases) != tc.aliases || v.PathAudit.Unresolved != 0 || len(v.PathAudit.InlinePods) != 1 {
			t.Fatal(v, v.PathAudit)
		}
	}
	v := pathInspection(t, declaredPaths(`"local":{}`, local, ""))
	if v.PathAudit.Unresolved == 0 || !slices.Contains(v.Blockers, "unresolved backing path in the storage inventory") {
		t.Fatal(v)
	}
}

func TestCopyWithUniqueHandleButAliasedNFSDirectory(t *testing.T) {
	c := snapshotCluster()
	addDerivative(c, "cloned", "PersistentVolumeClaim", "data")
	for k, data := range c {
		c[k] = strings.ReplaceAll(data, "disk.csi", "nfs.csi.k8s.io")
	}
	id := `"driver":"nfs.csi.k8s.io","volumeHandle"`
	c["persistentvolumes"] = strings.ReplaceAll(c["persistentvolumes"], id, nfsFields+","+id)
	v := checkedSnapshot(t, c)
	if len(v.Aliases) != 1 || v.SnapshotAudit.Unverified != 1 || v.SnapshotAudit.Copies[0].LinksMatch {
		t.Fatal(v.SnapshotAudit)
	}
	c["persistentvolumes"] = strings.Replace(c["persistentvolumes"], `"subdir":"db"`, `"subdir":"original"`, 1)
	if check := checkedSnapshot(t, c); len(check.Aliases) != 0 || !check.SnapshotAudit.Copies[0].LinksMatch {
		t.Fatal(check.SnapshotAudit)
	}
}
