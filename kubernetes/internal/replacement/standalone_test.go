package replacement

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

const copyName = "copy-001122334455"

func fixture() (json.RawMessage, Source) {
	s := Source{Name: "catalog", Namespace: "warehouse", Node: "worker-a", UID: "source", Version: "1",
		Container: "cache", Image: "example.com/apps/cache@sha256:" + strings.Repeat("a", 64)}
	return json.RawMessage(`{
	  "apiVersion":"v1","kind":"Pod",
	  "metadata":{"name":"catalog","namespace":"warehouse","uid":"source","resourceVersion":"1",
	    "generation":4,"managedFields":[{"manager":"user"}],"labels":{"app":"db"},"annotations":{"a":"data"}},
	  "spec":{"nodeName":"worker-a","nodeSelector":{"pool":"west"},"restartPolicy":"Always",
	    "schedulerName":"default-scheduler","automountServiceAccountToken":false,"enableServiceLinks":false,
	    "containers":[{"name":"cache","image":"example.com/apps/cache:live",
	        "command":["/run","--mode","stable"],"env":[{"name":"SITE","value":"secret"}],
	        "resources":{"limits":{"memory":"60Mi"}}}],
	    "tolerations":[{"key":"dedicated","value":"group","effect":"NoExecute","tolerationSeconds":9007199254740993}]},
	  "status":{"phase":"Running"}}`), s
}

func TestCandidatePreservesEffectiveIdentityAndEntireSpec(t *testing.T) {
	raw, s := fixture()
	before := bytes.Clone(raw)
	c, err := Build(raw, s, "worker-b", copyName)
	if err != nil {
		t.Fatal(err)
	}
	request, err := c.Request()
	if err != nil || !bytes.Equal(before, raw) || !bytes.Contains(request, []byte("9007199254740993")) {
		t.Fatal("source was mutated or integer precision lost")
	}
	meta, spec, ok := decode(request)
	if !ok || meta["namespace"] != s.Namespace || meta["name"] != copyName || meta["labels"].(object)[Route] != copyName ||
		!absent(meta, "managedFields", "generation", "uid", "resourceVersion") || spec["nodeName"] != nil ||
		spec["hostname"] != s.Name || spec["nodeSelector"].(object)["pool"] != "west" || spec["nodeSelector"].(object)[Hostname] != "worker-b" ||
		spec["runtimeClassName"] != "cmotion" || spec["containers"].([]any)[0].(object)["image"] != s.Image ||
		spec["schedulingGates"].([]any)[0].(object)["name"] != Gate || spec["readinessGates"].([]any)[0].(object)["conditionType"] != Verified {
		t.Fatal("invalid replacement")
	}
	if c.Compare(request).Matches() {
		t.Fatal("matched an unsubmitted template")
	}
	for _, tc := range []struct {
		name   string
		change func(object, object)
	}{
		{"valid", nil},
		{"old UID", func(m, s object) { m["uid"] = "source" }},
		{"wrong name", func(m, s object) { m["name"] = "elsewhere" }},
		{"namespace", func(m, s object) { m["namespace"] = "other" }},
		{"label drift", func(m, s object) { delete(m["labels"].(object), Route) }},
		{"annotations", func(m, s object) { delete(m, "annotations") }},
		{"owner", func(m, s object) { m["ownerReferences"] = []any{object{"name": "adopted"}} }},
		{"finalizer", func(m, s object) { m["finalizers"] = []string{"in-use"} }},
		{"deletion", func(m, s object) { m["deletionTimestamp"] = "now" }},
		{"bound", func(m, s object) { s["nodeName"] = "worker-b" }},
		{"gate lost", func(m, s object) { delete(s, "schedulingGates") }},
		{"new sidecar", func(m, s object) { s["initContainers"] = []any{object{"name": "agent"}} }},
		{"changed command", func(m, s object) { delete(s["containers"].([]any)[0].(object), "command") }},
		{"new environment", func(m, s object) { s["containers"].([]any)[0].(object)["env"] = "leak" }},
		{"changed resources", func(m, s object) { delete(s["containers"].([]any)[0].(object), "resources") }},
		{"lost placement", func(m, s object) { delete(s, "tolerations") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, s, _ := decode(request)
			m["uid"] = "new"
			m["resourceVersion"] = "5"
			if tc.change != nil {
				tc.change(m, s)
			}
			actual, _ := json.Marshal(object{"apiVersion": "v1", "kind": "Pod", "metadata": m, "spec": s, "status": object{"phase": "Pending"}})
			comparison := c.Compare(actual)
			if comparison.Matches() != (tc.change == nil) {
				t.Fatal(comparison)
			}
			report, _ := json.Marshal(comparison)
			if bytes.Contains(report, []byte("secret")) || bytes.Contains(report, []byte("leak")) {
				t.Fatal("private report")
			}
		})
	}
}

func TestStandAloneRejectsSourceDrift(t *testing.T) {
	raw, s := fixture()
	for _, edit := range []func(object, object){
		func(m, s object) { m["uid"] = "other" }, func(m, s object) { m["resourceVersion"] = "older" },
		func(m, s object) { m["ownerReferences"] = []any{object{}} }, func(m, s object) { m["labels"].(object)[Route] = "collision" },
		func(m, s object) { s["schedulingGates"] = []any{object{}} }, func(m, s object) { s["volumes"] = []any{object{}} },
		func(m, s object) { s["ephemeralContainers"] = []any{object{}} }, func(m, s object) { s["hostPID"] = true },
		func(m, s object) { s["runtimeClassName"] = "foreign" }, func(m, s object) { s["schedulerName"] = "other" },
		func(m, s object) { s["nodeSelector"].(object)[Hostname] = "worker-a" },
		func(m, s object) { s["containers"].([]any)[0].(object)["image"] = "other:tag" },
		func(m, s object) { s["containers"].([]any)[0].(object)["lifecycle"] = object{} },
		func(m, s object) { s["automountServiceAccountToken"] = true },
	} {
		meta, spec, _ := decode(raw)
		edit(meta, spec)
		bad, _ := json.Marshal(object{"apiVersion": "v1", "kind": "Pod", "metadata": meta, "spec": spec})
		if _, err := Build(bad, s, "worker-b", copyName); err == nil {
			t.Fatal("unsafe source accepted")
		}
	}
	for _, name := range []string{"catalog", "--other", "copy-abc", "copy-1122334455667"} {
		if _, err := Build(raw, s, "worker-b", name); err == nil {
			t.Fatal("unexpected name", name)
		}
	}
	if _, err := Build(raw, s, s.Node, copyName); err == nil {
		t.Fatal("self migration")
	}
}

func TestRetargetLocalClaim(t *testing.T) {
	raw, s := fixture()
	meta, spec, _ := decode(raw)
	s.RestartPolicy = "Never"
	spec["restartPolicy"] = "Never"
	container := spec["containers"].([]any)[0].(object)
	container["volumeMounts"] = []any{object{"name": "data", "mountPath": "/data"}}
	spec["volumes"] = []any{object{"name": "data", "persistentVolumeClaim": object{"claimName": "data-a"}}}
	encode := func(m, spec object) json.RawMessage {
		raw, err := json.Marshal(object{"apiVersion": "v1", "kind": "Pod", "metadata": m, "spec": spec})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	in := encode(meta, spec)
	if _, err := Build(in, s, "worker-b", copyName); err == nil {
		t.Fatal("implicitly switched to local storage")
	}
	kept, err := KeepLocal(in, s, "worker-b", copyName, "data-a")
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := kept.Request()
	_, reserved, ok := decode(manifest)
	if err != nil || !ok || reserved["nodeName"] != nil || !bytes.Contains(manifest, []byte("data-a")) ||
		reserved["nodeSelector"].(object)[Hostname] != "worker-b" || reserved["schedulingGates"] == nil {
		t.Fatal("lost original claim or gate")
	}
	for _, other := range []string{"", "data-b"} {
		if _, err := KeepLocal(in, s, "worker-b", copyName, other); err == nil {
			t.Fatal("unbound retained claim")
		}
	}
	c, err := BuildLocal(in, s, "worker-b", copyName, "data-a", "data-b")
	if err != nil {
		t.Fatal(err)
	}
	request, err := c.Request()
	m, out, ok := decode(request)
	if err != nil || !ok || m["labels"].(object)[Route] != nil || !bytes.Contains(request, []byte("data-b")) ||
		bytes.Contains(request, []byte("data-a")) || !bytes.Contains(request, []byte("secret")) {
		t.Fatal("wrong local replacement")
	}
	m["uid"] = "pending"
	if !c.Compare(encode(m, out)).Matches() {
		t.Fatal("no match")
	}
	out["volumes"] = spec["volumes"]
	if c.Compare(encode(m, out)).Matches() {
		t.Fatal("admission switched back to source")
	}
	for _, pair := range [][2]string{{"data-a", "data-a"}, {"data-b", "data-a"}, {"data-a", "../data-b"}, {"", "b"}} {
		if _, err := BuildLocal(in, s, "worker-b", copyName, pair[0], pair[1]); err == nil {
			t.Fatal("accepted incorrect pair")
		}
	}
	for _, edit := range [][2]string{
		{`"mountPath":"/data"`, `"mountPath":"/tmp"`},
		{`"mountPath":"/data"`, `"mountPath":"/data","subPath":"a"`},
		{`"mountPath":"/data"`, `"mountPath":"/data","readOnly":true`},
		{`"claimName":"data-a"`, `"claimName":"data-a","readOnly":true`},
		{`"volumes":[`, `"volumes":[{"name":"cache","emptyDir":{}},`},
		{`"volumeMounts":[`, `"volumeMounts":[{"name":"data","mountPath":"/again"},`},
		{`"volumeMounts":`, `"volumeDevices":[{}],"volumeMounts":`},
		{"Never", "Always"},
	} {
		bad := bytes.Replace(in, []byte(edit[0]), []byte(edit[1]), 1)
		s.RestartPolicy = ""
		if _, err := BuildLocal(bad, s, "worker-b", copyName, "data-a", "data-b"); err == nil {
			t.Fatal(edit)
		}
	}
}
