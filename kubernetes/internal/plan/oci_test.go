package plan

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus/testfixture"
)

func ociTask(t *testing.T, a *cristatus.Receipt, now time.Time, replacements ...string) {
	t.Helper()
	raw := strings.NewReplacer(replacements...).Replace(testfixture.Spec(a.Target()))
	value, err := ocistatus.Inspect([]byte(raw), a.Target(), now)
	if err != nil {
		t.Fatal(err)
	}
	a.OCI = value
}

func ociWorkload(t *testing.T, sidecar bool) (cluster, Options) {
	t.Helper()
	c, o := reportedTask(t, sidecar)
	c["pods"] = strings.Replace(c["pods"], `"QoSClass":""`, `"QoSClass":"Burstable"`, 1)
	o.AuditOCI = true
	for idx := range o.CRI {
		ociTask(t, &o.CRI[idx], time.Now())
	}
	return c, o
}

func TestExistingImageResolution(t *testing.T) {
	c, o := ociWorkload(t, false)
	check := func(pinned, matched, blocked bool) {
		t.Helper()
		r, err := Inspect(t.Context(), c, o)
		if err != nil || r.Executable || !r.OCIAudited || len(r.Pods) != 1 {
			t.Fatal(r, err)
		}
		item := r.Pods[0].Containers[0]
		if item.Pinned != pinned || item.OCI == nil || item.OCI.ImageMatch != matched || !item.OCI.AccountMatch || !item.OCI.VolumeMatch || !item.OCI.QoSMatch ||
			(len(r.Blockers) != 0) != blocked || slices.Contains(r.Pods[0].Blockers, "image must be pinned by digest") != (!pinned && blocked) {
			t.Fatal(item, r.Pods[0].Blockers)
		}
		body, _ := json.Marshal(r)
		for _, private := range []string{"imageKey", "accountKey", "namespaceKey", "mountKey", "checksum", "observedAtMs", o.CRI[0].OCI.Checksum, o.CRI[0].Image, o.CRI[0].Sandbox} {
			if strings.Contains(string(body), private) {
				t.Fatal("private receipt leaked")
			}
		}
	}
	check(true, true, false)
	a := &o.CRI[0]
	c["pods"] = strings.Replace(c["pods"], a.Image, "db:stable", 1)
	check(false, false, true)
	ociTask(t, a, time.Now(), a.Image, "db:stable")
	check(false, true, false)
	o.AuditOCI = false // supplied evidence is always checked
	check(false, true, false)
	c["pods"] = strings.Replace(c["pods"], "db:stable", "db:next", 1)
	check(false, false, true)
	c["pods"] = strings.Replace(c["pods"], "db:next", "db:stable", 1)
	a.Handler = "foreign"
	check(false, true, true)
	a.Handler = ""
	a.OCI = ocistatus.Receipt{}
	plain, err := Inspect(t.Context(), c, o)
	if err != nil || plain.OCIAudited || !slices.Contains(plain.Pods[0].Blockers, "image must be pinned by digest") {
		t.Fatal("tag without OCI observation", err)
	}
}

func TestFreshCompleteLayouts(t *testing.T) {
	for _, mode := range []string{"all absent", "mixed", "none", "stale", "future", "foreign", "edited"} {
		c, o := ociWorkload(t, true)
		switch mode {
		case "all absent":
			o.CRI = nil
		case "mixed":
			o.CRI[1].OCI = ocistatus.Receipt{}
		case "none":
			o.CRI[0].OCI = ocistatus.Receipt{}
			o.CRI[1].OCI = ocistatus.Receipt{}
		case "stale":
			ociTask(t, &o.CRI[1], time.Now().Add(-121*time.Second))
		case "future":
			ociTask(t, &o.CRI[1], time.Now().Add(9*time.Second))
		case "foreign":
			o.CRI[1].OCI = o.CRI[0].OCI
		case "edited":
			o.CRI[1].OCI.Hooks = true
		}
		if _, err := Inspect(t.Context(), c, o); err == nil {
			t.Fatal("accepted", mode)
		}
	}
	c, o := ociWorkload(t, true)
	ociTask(t, &o.CRI[1], time.Now(), "/proc/33/", "/proc/44/")
	r, err := Inspect(t.Context(), c, o)
	if err != nil || r.Pods[0].Containers[0].CRI != "conflict" || r.Pods[0].Containers[1].CRI != "conflict" {
		t.Fatal("mixed namespace group", err)
	}
}

func TestLayoutBlockers(t *testing.T) {
	for _, test := range []struct{ old, new, reason string }{
		{`"gid":999`, `"gid":998`, "account"}, {"/burstable/", "/besteffort/", "cgroup"},
		{"/proc/33/ns/ipc", "/proc/44/ns/ipc", "namespaces"}, {`"capabilities":{}`, `"capabilities":{"ambient":["CAP_KILL"]}`, "security"},
		{"/etc/hosts", "/unexpected", "mounts"},
	} {
		c, o := ociWorkload(t, false)
		ociTask(t, &o.CRI[0], time.Now(), test.old, test.new)
		r, err := Inspect(t.Context(), c, o)
		if err != nil || len(r.Blockers) == 0 || !strings.Contains(strings.Join(r.Pods[0].Blockers, " "), test.reason) {
			t.Fatal(test, err, r)
		}
	}
}

func TestLayoutBindings(t *testing.T) {
	var p pod
	if err := json.Unmarshal([]byte(`{"metadata":{"namespace":"app"},"spec":{"containers":[{"name":"db","volumeMounts":[
	{"name":"data","mountPath":"/data"},{"name":"settings","mountPath":"/input"}]}],"volumes":[
	{"name":"settings","configMap":{}},{"name":"data","persistentVolumeClaim":{"claimName":"store"}}]}}`), &p); err != nil {
		t.Fatal(err)
	}
	var c claim
	c.Metadata = meta{Namespace: "app", Name: "store", UID: "claim"}
	c.Status.Phase, c.Spec.VolumeName = "Bound", "disk"
	var pv persistentVolume
	pv.Metadata = meta{Name: "disk", UID: "pv"}
	pv.Status.Phase = "Bound"
	pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.Namespace, pv.Spec.ClaimRef.UID = "store", "app", "claim"
	pv.Spec.Local = &hostSource{}
	i := inventory{storage: storage{claims: []claim{c}, volumes: map[string]persistentVolume{"disk": pv}}}
	spec := p.Spec.Containers[0]
	expected := []ocistatus.VolumeMount{{Kind: "local-volume", Name: "disk", Destination: "/data"}, {Kind: "configmap", Name: "settings", Destination: "/input", ReadOnly: true}}
	match := func(want bool) {
		t.Helper()
		o := ocistatus.Receipt{Facts: ocistatus.Facts{VolumeMounts: 2}, MountKey: ocistatus.MountKey(expected)}
		if i.volumeMatch(p, spec, o) != want {
			t.Fatal("mount mismatch")
		}
	}
	match(true)
	expected[0].Kind = "csi"
	match(false)
	pv.Spec.Local = nil
	if err := json.Unmarshal([]byte(`{"spec":{"csi":{"driver":"example.org"}}}`), &pv); err != nil {
		t.Fatal(err)
	}
	i.volumes["disk"] = pv
	match(true)
	expected[0].Name = "other"
	match(false)
	expected[0].Name = "disk"
	expected[1].ReadOnly = false
	match(false)
	expected[1].ReadOnly = true
	spec.VolumeMounts[0].MountPath = "/new"
	match(false)
	spec.VolumeMounts[0].MountPath = "/data"
	i.claims[0].Metadata.UID = "new"
	match(false)
}

func TestExecutionComparisonKeyStaysPrivate(t *testing.T) {
	c, opts := ociWorkload(t, false)
	r := &opts.CRI[0]
	key := strings.Repeat("e", 64)
	layout, err := r.OCI.WithExecution(r.Target(), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.WithExecution(r.Target(), key); err == nil {
		t.Fatal("overwrote evidence")
	}
	r.OCI = layout
	plan, err := Inspect(t.Context(), c, opts)
	if err != nil || plan.Executable || !plan.Pods[0].Containers[0].OCI.ExecutionLayout {
		t.Fatal("layout incorrectly upgraded or dropped", err)
	}
	body, _ := json.Marshal(plan)
	if strings.Contains(string(body), "executionKey") || strings.Contains(string(body), key) || strings.Contains(string(body), layout.Checksum) {
		t.Fatal("private execution fingerprint in report")
	}
}
