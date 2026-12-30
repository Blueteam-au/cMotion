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
