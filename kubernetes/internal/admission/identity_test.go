package admission

import (
	"strings"
	"testing"
)

const account = "11111111-1111-1111-1111-111111111111"
const other = "22222222-2222-2222-2222-222222222222"

func TestAdmissionIdentity(t *testing.T) {
	group := []string{"system:authenticated", "system:serviceaccounts", "system:serviceaccounts:kube-system"}
	for kind, name := range map[string]string{"ReplicaSet": "replicaset-controller", "StatefulSet": "statefulset-controller"} {
		u := Caller{"system:serviceaccount:kube-system:" + name, account, group}
		if !u.Authorized(kind, account, false, false) {
			t.Fatal("valid controller refused")
		}
		if u.Authorized(kind, other, false, false) || u.Authorized(kind, "", false, false) || u.Authorized(kind, account, false, true) ||
			u.Authorized(kind, account, true, true) || u.Authorized("Deployment", account, false, false) {
			t.Fatal("unreserved caller")
		}
		for pos := range group {
			bad := u
			bad.Groups = append(append([]string{}, group[:pos]...), group[pos+1:]...)
			if bad.Authorized(kind, account, false, false) {
				t.Fatal("missing group")
			}
		}
		u.Username = "system:serviceaccount:app:" + name
		if u.Authorized(kind, account, false, false) {
			t.Fatal("namespace mismatch")
		}
	}
	admin := Caller{Username: "system:admin", Groups: []string{"system:authenticated", "system:masters"}}
	other := admin
	other.Username = "other"
	if other.Authorized("ReplicaSet", account, true, true) || !admin.Authorized("ReplicaSet", account, true, true) || admin.Authorized("ReplicaSet", account, false, false) ||
		admin.Authorized("ReplicaSet", account, true, false) {
		t.Fatal("preview crossover")
	}
}

func TestMarker(t *testing.T) {
	tx := strings.Repeat("a", 64)
	if Marker(account, tx, false) == "" || Marker(account, tx, false) == Marker(account, tx, true) ||
		Marker(other, tx, false) == Marker(account, tx, false) || Marker(account, "", false) != "" || Marker("", tx, true) != "" ||
		!ValidIdentities(account, other, "version") || ValidIdentities(account, account, "version") ||
		ValidIdentities(account, other, "") {
		t.Fatal("ambiguous marker")
	}
}
