package plan

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const runtimeClass = "runtimeclasses.node.k8s.io cmotion"

type previewCluster struct {
	cluster
	response func(json.RawMessage) (json.RawMessage, error)
}

func (c previewCluster) PreviewPod(_ context.Context, raw json.RawMessage) (json.RawMessage, error) {
	return c.response(raw)
}

func standaloneCluster() (cluster, Options) {
	c := base()
	c["nodes b"] = strings.Replace(c["nodes b"], `"labels":{`, `"labels":{"kubernetes.io/hostname":"b",`, 1)
	c["pods"] = strings.NewReplacer(`"metadata":`, `"apiVersion":"v1","kind":"Pod","metadata":`,
		`"nodeName":"a"`, `"nodeName":"a","schedulerName":"default-scheduler","enableServiceLinks":false,"automountServiceAccountToken":false`,
		`"imageID":"digest"`, `"imageID":"db@sha256:`+strings.Repeat("a", 64)+`"`).Replace(c["pods"])
	c["pods db-0"] = strings.TrimSuffix(strings.TrimPrefix(c["pods"], `{"items":[`), "]}")
	c[runtimeClass] = `{"metadata":{"name":"cmotion","uid":"class-id","resourceVersion":"9"},"handler":"cmotion"}`
	return c, Options{Resource: "pod/db-0", Namespace: "app", To: "b", AuditAdmission: true}
}

func admitted(t *testing.T, raw json.RawMessage, name string) string {
	t.Helper()
	var p map[string]any
	if json.Unmarshal(raw, &p) != nil {
		t.Fatal("invalid dry run input")
	}
	meta := p["metadata"].(map[string]any)
	if meta["uid"] != nil || p["status"] != nil || meta["resourceVersion"] != nil ||
		!strings.Contains(string(raw), "dont-print") || !strings.Contains(string(raw), "schedulingGates") {
		t.Fatal("missing application fields or stale assignment")
	}
	meta["uid"] = "other"
	if name != "" {
		meta["resourceVersion"] = "12"
		meta["name"] = name
		meta["labels"].(map[string]any)["cmotion.blueteam.au/route"] = name
		p["status"] = map[string]any{"phase": "Pending"}
	}
	data, _ := json.Marshal(p)
	return string(data)
}

func TestAdmissionPreviewDoesNotExposeWorkloadOrDiagnostic(t *testing.T) {
	for _, mode := range []string{"match", "denied", "pod", "class", "changed", "ineligible"} {
		t.Run(mode, func(t *testing.T) {
			c, o := standaloneCluster()
			calls := 0
			response := func(raw json.RawMessage) (json.RawMessage, error) {
				calls++
				out := admitted(t, raw, "")
				switch mode {
				case "denied":
					return nil, errors.New("dont-print denied by webhook")
				case "class":
					c[runtimeClass] = strings.Replace(c[runtimeClass], "class-id", "other", 1)
				case "pod":
					c["pods db-0"] = strings.Replace(c["pods db-0"], `"resourceVersion":"4"`, `"resourceVersion":"5"`, 1)
				case "changed":
					out = strings.Replace(out, "dont-print", "changed-secret", 1)
				}
				return json.RawMessage(out), nil
			}
			if mode == "ineligible" {
				c["pods db-0"] = strings.Replace(c["pods db-0"], "default-scheduler", "other", 1)
			}
			r, err := Inspect(context.Background(), previewCluster{c, response}, o)
			if err != nil || r.Executable || len(r.Pods) != 1 || r.Pods[0].Admission == nil {
				t.Fatal(err)
			}
			want := map[string]string{"match": "match", "denied": "unavailable", "pod": "stale", "class": "stale", "changed": "changed", "ineligible": "ineligible"}
			a := r.Pods[0].Admission
			if a.Result != want[mode] || a.Reservation != nil || a.Source != r.Subject || calls > 1 || (calls == 0) != (mode == "ineligible") ||
				mode != "match" && (len(r.Pods[0].Blockers) == 0 || len(r.Blockers) == 0) {
				t.Fatal(a.Result, r.Blockers)
			}
			data, _ := json.Marshal(r)
			for _, secret := range []string{"dont-print", "changed-secret", "PRIVATE", "denied by webhook"} {
				if strings.Contains(string(data), secret) {
					t.Fatal("private field in report")
				}
			}
		})
	}
}

func TestReadOnlyReservationUsesRealPendingPod(t *testing.T) {
	c, o := standaloneCluster()
	const live = "copy-123456789abc"
	var actual string
	record := func(raw json.RawMessage) (json.RawMessage, error) {
		actual = admitted(t, raw, live)
		return json.RawMessage(admitted(t, raw, "")), nil
	}
	if _, err := Inspect(context.Background(), previewCluster{c, record}, o); err != nil || actual == "" {
		t.Fatal(err)
	}
	o.Reservation = live
	if o.Validate() == nil {
		t.Fatal("allowed ambiguous preview")
	}
	o.AuditAdmission = false
	for _, change := range []struct{ key, value string }{
		{"", ""}, {`"phase":"Pending"`, `"phase":"Running"`}, {`"phase":"Pending"`, `"phase":"Pending","podIP":"192.0.2.1"`},
		{`"resourceVersion":"12"`, `"resourceVersion":""`}, {"dont-print", "changed"}, {"cmotion.blueteam.au/staged", "other"},
		{`"uid":"other"`, `"uid":"pod"`},
	} {
		c["pods "+live] = strings.Replace(actual, change.key, change.value, 1)
		// cluster only permits get operations and panics on any write.
		r, err := Inspect(context.Background(), c, o)
		if err != nil || r.Executable {
			t.Fatal(err)
		}
		a := r.Pods[0].Admission
		if change.key == "" {
			if a.Result != "match" || a.Reservation == nil || a.Reservation.UID != "other" || a.Reservation.Version != "12" ||
				a.Reservation.Name != live || !a.Comparison.Matches() {
				t.Fatal(a)
			}
		} else if a.Result == "match" || len(r.Blockers) == 0 {
			t.Fatal("admitted unexpected object", change.key)
		}
	}
}

func TestAdmissionKeepsDefaultRestartBlockerAndPolicy(t *testing.T) {
	for _, policy := range []string{"Always", "OnFailure"} {
		c, o := standaloneCluster()
		c["pods"] = strings.Replace(c["pods"], "Never", policy, 1)
		c["pods db-0"] = strings.Replace(c["pods db-0"], "Never", policy, 1)
		calls := 0
		k := previewCluster{c, func(raw json.RawMessage) (json.RawMessage, error) {
			calls++
			if !strings.Contains(string(raw), `"restartPolicy":"`+policy+`"`) {
				t.Fatal("changed policy")
			}
			return json.RawMessage(admitted(t, raw, "")), nil
		}}
		r, err := Inspect(context.Background(), k, o)
		if err != nil || calls != 1 || r.Executable || r.Pods[0].RestartPolicy != policy ||
			r.Pods[0].Admission.RestartPolicy != policy || r.Pods[0].Admission.Result != "match" ||
			!strings.Contains(strings.Join(r.Pods[0].Blockers, " "), "standalone Pod may restart") {
			t.Fatal(policy, err, calls)
		}
		c["pods db-0"] = strings.Replace(c["pods db-0"], policy, "Never", 1)
		r, err = Inspect(context.Background(), k, o)
		if err != nil || calls != 1 || r.Pods[0].Admission.Result != "ineligible" {
			t.Fatal("changed source reached admission", calls, err)
		}
	}
}

func localAdmission() (cluster, Options) {
	c, o := standaloneCluster()
	_, disks := replicaFixture()
	for k, v := range disks {
		c[k] = strings.NewReplacer(`"metadata":{`, `"metadata":{"resourceVersion":"33",`,
			"node-b", "uid-b", "node-a", "uid-a").Replace(v)
	}
	c["persistentvolumeclaims"] = c["persistentvolumeclaims --all-namespaces"]
	c["pods db-0"] = strings.NewReplacer(`"nodeName":"a"`, `"volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"a"}}],"nodeName":"a"`,
		`"securityContext":`, `"volumeMounts":[{"name":"data","mountPath":"/data"}],"securityContext":`).Replace(c["pods db-0"])
	c["pods"] = `{"items":[` + c["pods db-0"] + `]}`
	c["pods --all-namespaces"] = c["pods"]
	o.AuditVolumes = true
	o.StandbyClaim = "b"
	return c, o
}

func TestLocalReservationPinsBothVolumesAndOnlyPendingConsumer(t *testing.T) {
	c, o := localAdmission()
	const name = "copy-aaaaaaaaaaaa"
	var pending string
	preview := func(raw json.RawMessage) (json.RawMessage, error) {
		if !strings.Contains(string(raw), `"claimName":"b"`) || strings.Contains(string(raw), "cmotion.blueteam.au/route") {
			t.Fatal("incorrect reservation")
		}
		var x map[string]any
		b := admitted(t, raw, "")
		if json.Unmarshal([]byte(b), &x) != nil {
			t.Fatal("invalid dry run")
		}
		meta := x["metadata"].(map[string]any)
		meta["name"] = name
		meta["resourceVersion"] = "211"
		x["status"] = map[string]string{"phase": "Pending"}
		body, _ := json.Marshal(x)
		pending = string(body)
		return json.RawMessage(b), nil
	}
	check := func(api reader, valid bool) {
		t.Helper()
		r, err := Inspect(t.Context(), api, o)
		if err != nil || r.Executable || len(r.Pods) != 1 || r.Pods[0].Admission == nil {
			t.Fatal(err)
		}
		a := r.Pods[0].Admission
		if (a.Result == "match") != valid || valid && (a.Replica == nil || a.Replica[0].Claim.UID != "claim-a" || a.Replica[1].Volume.UID != "disk-b" ||
			(a.Reservation != nil) == o.AuditAdmission) {
			t.Fatal(a, r.Blockers)
		}
		out, _ := json.Marshal(r)
		if strings.Contains(string(out), "private-root") || strings.Contains(string(out), "dont-print") {
			t.Fatal("leaked workload")
		}
	}
	check(previewCluster{c, preview}, true)
	pvs := c["persistentvolumes"]
	check(previewCluster{c, func(in json.RawMessage) (json.RawMessage, error) {
		c["persistentvolumes"] = strings.Replace(pvs, `"33"`, `"45"`, 1)
		return preview(in)
	}}, false)
	c["persistentvolumes"] = pvs
	o.AuditAdmission = false
	o.Reservation = name
	c["pods "+name] = pending
	pods := `{"items":[` + c["pods db-0"] + `,` + pending + `]}`
	c["pods"] = pods
	check(c, false)
	c["pods --all-namespaces"] = pods
	check(c, true)
	for _, edit := range [][2]string{
		{"staged", "bypass"}, {`"211"`, `"212"`}, {`"other"`, `"stray"`},
		{`"claimName":"b"`, `"claimName":"a"`}, {`"Pending"`, `"Running"`},
		{`"schedulerName":`, `"nodeName":"b","schedulerName":`},
	} {
		c["pods --all-namespaces"] = strings.Replace(pods, edit[0], edit[1], 1)
		check(c, false)
	}
	c["pods --all-namespaces"] = strings.TrimSuffix(pods, "]}") + "," + pending + "]}"
	check(c, false)
	c["pods --all-namespaces"] = pods
	c["pods "+name] = strings.Replace(pending, `"claimName":"b"`, `"claimName":"a"`, 1)
	check(c, false)
}
