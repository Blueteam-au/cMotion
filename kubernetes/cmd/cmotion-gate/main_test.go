package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const accountID = "11111111-1111-1111-1111-111111111111"

var transactionID = strings.Repeat("a", 64)

func TestAdmission(t *testing.T) {
	r := reservation{ServiceAccountUID: accountID, Tx: transactionID, App: "sample", Revision: "rev", Node: "worker-b", Hostname: "sample-original", Owner: owner{"ReplicaSet", "r", "owner"}}
	raw := `{"userInfo":{"username":"system:serviceaccount:kube-system:replicaset-controller",
		"uid":"` + accountID + `","groups":["system:authenticated","system:serviceaccounts","system:serviceaccounts:kube-system"]},
		"uid":"review","namespace":"motion-runtime","operation":"CREATE",
		"resource":{"version":"v1","resource":"pods"},
		"object":{"metadata":{"namespace":"motion-runtime","labels":{"app":"sample","pod-template-hash":"rev"},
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
	if json.Unmarshal(data, &ops) != nil || len(ops) != 6 || ops[0].Path != "/spec/schedulingGates" ||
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
	if !strings.Contains(string(data), "controller:"+accountID+":"+transactionID) {
		t.Fatal("missing durable correlation")
	}
	for _, edit := range []func(*request){
		func(a *request) { a.UserInfo.Username = "system:admin" },
		func(a *request) { a.UserInfo.UID = "22222222-2222-2222-2222-222222222222" },
		func(a *request) { a.UserInfo.Username = "system:serviceaccount:kube-system:statefulset-controller" },
		func(a *request) { a.UserInfo.Groups = nil },
		func(a *request) {
			a.Object.Metadata.Annotations = map[string]string{"cmotion.blueteam.au/admission": "another"}
		},
		func(a *request) { a.Object.Metadata.Name = "sample-probe" },
	} {
		bad := q
		edit(&bad)
		if _, err = r.patch(bad); err == nil {
			t.Fatal("unverified caller or duplicate marker")
		}
	}
	withAnnotation := q
	withAnnotation.Object.Metadata.Annotations = map[string]string{"existing": "keep"}
	if stamped, e := r.patch(withAnnotation); e != nil || !strings.Contains(string(stamped), "/metadata/annotations/cmotion.blueteam.au~1admission") {
		t.Fatal("annotation merge", e)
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
	r.Slot = "0"
	if data, err = r.patch(q); err != nil || json.Unmarshal(data, &ops) != nil || len(ops) != 7 ||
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
	r.Owner.Kind = "ReplicaSet"
	q.Object.Metadata.OwnerReferences[0].Kind = "ReplicaSet"
	r.Slot = "1"
	if data, err = r.patch(q); err != nil || json.Unmarshal(data, &ops) != nil || len(ops) != 7 || ops[5].Value != "1" {
		t.Fatal("wrong second replica", err)
	}
	for _, slot := range []string{"-1", "2", "01", "other"} {
		r.Slot = slot
		if _, err = r.patch(q); err == nil {
			t.Fatal("accepted invalid slot", slot)
		}
	}
	r.Slot, r.Revision = "1", "changed"
	if _, err = r.patch(q); err == nil {
		t.Fatal("accepted changed rollout")
	}
}

func TestReserveStatefulOrdinal(t *testing.T) {
	r := reservation{ServiceAccountUID: accountID, Tx: transactionID, App: "store", Node: "worker-b", Hostname: "store-1", Slot: "1", Revision: "store-rev",
		Owner: owner{"StatefulSet", "store", "owner"}}
	raw := `{"userInfo":{"username":"system:serviceaccount:kube-system:statefulset-controller",
		"uid":"` + accountID + `","groups":["system:authenticated","system:serviceaccounts","system:serviceaccounts:kube-system"]},
		"uid":"review","namespace":"motion-runtime","operation":"CREATE",
		"resource":{"version":"v1","resource":"pods"},
		"object":{"metadata":{"namespace":"motion-runtime","name":"store-1",
		"labels":{"app":"store","apps.kubernetes.io/pod-index":"1","statefulset.kubernetes.io/pod-name":"store-1","controller-revision-hash":"store-rev"},
		"ownerReferences":[{"apiVersion":"apps/v1","kind":"StatefulSet","name":"store","uid":"owner","controller":true}]},
		"spec":{"containers":[{}],"automountServiceAccountToken":false,"schedulerName":"default-scheduler","restartPolicy":"Always"}}}`
	var q request
	if err := json.Unmarshal([]byte(raw), &q); err != nil {
		t.Fatal(err)
	}
	if data, err := r.patch(q); err != nil || strings.Contains(string(data), "/metadata/labels") {
		t.Fatal("invalid StatefulSet route", err)
	}
	for _, pair := range [][2]string{
		{`"name":"store-1"`, `"name":"store-0"`}, {`"name":"store-1"`, `"name":"store-probe"`},
		{`"store-rev"`, `"different"`}, {`"1"`, `"0"`},
		{`pod-name":"store-1"`, `pod-name":"store-0"`},
	} {
		var bad request
		if err := json.Unmarshal([]byte(strings.Replace(raw, pair[0], pair[1], 1)), &bad); err != nil {
			t.Fatal(err)
		}
		if _, err := r.patch(bad); err == nil {
			t.Error("admitted wrong ordinal", pair)
		}
	}
	q.DryRun = true
	q.UserInfo.Username = "system:admin"
	q.UserInfo.Groups = []string{"system:authenticated", "system:masters"}
	q.Object.Metadata.Name = "store-probe"
	if data, err := r.patch(q); err != nil || !strings.Contains(string(data), "preview:"+accountID+":"+transactionID) {
		t.Fatal("preview refused", err)
	}
	q.Object.Metadata.Labels["apps.kubernetes.io/pod-index"] = "0"
	if _, err := r.patch(q); err == nil {
		t.Fatal("dry run skipped ordinal validation")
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
