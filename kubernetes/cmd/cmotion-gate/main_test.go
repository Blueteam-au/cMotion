package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdmission(t *testing.T) {
	r := reservation{App: "sample", Node: "worker-b", Hostname: "sample-original", Owner: owner{"ReplicaSet", "r", "owner"}}
	raw := `{"uid":"review","namespace":"motion-runtime","operation":"CREATE",
		"resource":{"version":"v1","resource":"pods"},
		"object":{"metadata":{"namespace":"motion-runtime","labels":{"app":"sample"},
		"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"r","uid":"owner","controller":true}]},
		"spec":{"containers":[{}],"automountServiceAccountToken":false,"schedulerName":"default-scheduler","restartPolicy":"Always"}}}`
	var q request
	if err := json.Unmarshal([]byte(raw), &q); err != nil {
		t.Fatal(err)
	}
	data, err := r.patch(q)
	if err != nil {
		t.Fatal(err)
	}
	var ops []struct {
		Op, Path string
		Value    any
	}
	if json.Unmarshal(data, &ops) != nil || len(ops) != 5 || ops[0].Path != "/spec/schedulingGates" ||
		ops[4].Path != "/spec/hostname" || ops[4].Value != "sample-original" ||
		ops[1].Value != "cmotion" || ops[2].Value.(map[string]any)["kubernetes.io/hostname"] != "worker-b" ||
		ops[3].Path != "/spec/readinessGates" || ops[3].Value.([]any)[0].(map[string]any)["conditionType"] != "cmotion.blueteam.au/Verified" {
		t.Fatal(string(data))
	}
	for _, pair := range [][2]string{
		{"CREATE", "UPDATE"}, {"motion-runtime", "other"}, {"sample", "other"}, {"ReplicaSet", "StatefulSet"},
		{"owner\"", "different\""}, {"Always", "Never"}, {"false", "true"}, {"default-scheduler", "custom"},
		{"[{}]", "[{},{}]"}, {"\"schedulerName\"", "\"nodeName\":\"worker-a\",\"schedulerName\""},
		{"\"schedulerName\"", "\"readinessGates\":[{}],\"schedulerName\""},
		{"\"schedulerName\"", "\"hostname\":\"wrong\",\"schedulerName\""},
	} {
		bad := strings.Replace(raw, pair[0], pair[1], 1)
		var test request
		if bad == raw || json.Unmarshal([]byte(bad), &test) != nil {
			t.Fatal(pair)
		}
		if _, err = r.patch(test); err == nil {
			t.Errorf("unexpected admission for %v", pair)
		}
	}
	if _, err = (reservation{}).patch(q); err == nil {
		t.Fatal("accepted missing reservation")
	}
	q.Object.Spec.NodeSelector = map[string]string{"pool": "shared"}
	if _, err = r.patch(q); err == nil {
		t.Fatal("unrecorded node selector")
	}
	r.NodeSelector = map[string]string{"pool": "shared"}
	if data, err = r.patch(q); err != nil || json.Unmarshal(data, &ops) != nil ||
		ops[2].Value.(map[string]any)["pool"] != "shared" || ops[2].Value.(map[string]any)["kubernetes.io/hostname"] != "worker-b" ||
		len(r.NodeSelector) != 1 || len(q.Object.Spec.NodeSelector) != 1 {
		t.Fatal("selector was lost or the request changed", err)
	}
	r.NodeSelector["kubernetes.io/hostname"] = "worker-b"
	q.Object.Spec.NodeSelector = r.NodeSelector
	if _, err = r.patch(q); err == nil {
		t.Fatal("accepted an original hostname constraint")
	}
	r.NodeSelector, q.Object.Spec.NodeSelector = nil, nil
	r.ReplicaSlot = true
	if data, err = r.patch(q); err != nil || json.Unmarshal(data, &ops) != nil || len(ops) != 6 ||
		ops[5].Path != "/metadata/labels/slot" || ops[5].Value != "0" {
		t.Fatal("missing dedicated replica route", err)
	}
	q.Object.Metadata.Labels["slot"] = "1"
	if _, err = r.patch(q); err == nil {
		t.Fatal("overwrote a peer label")
	}
	delete(q.Object.Metadata.Labels, "slot")
	r.Owner.Kind = "StatefulSet"
	q.Object.Metadata.OwnerReferences[0].Kind = "StatefulSet"
	if _, err = r.patch(q); err == nil {
		t.Fatal("overrode native StatefulSet ordinal routing")
	}
	r.ReplicaSlot = false
	if _, err = r.patch(q); err != nil {
		t.Fatal(err)
	}
}

func TestDenyInvalidReview(t *testing.T) {
	for _, body := range []string{"bad", "{}", `{"kind":"AdmissionReview","apiVersion":"admission.k8s.io/v1"}`} {
		w := httptest.NewRecorder()
		admit(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}
