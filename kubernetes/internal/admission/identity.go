// Package admission holds the identity contract shared by the isolated
// controller webhook and the cMotion experiment's decision journal.
package admission

import (
	"regexp"
	"slices"
)

const Annotation = "cmotion.blueteam.au/admission"

var (
	objectUID   = regexp.MustCompile("^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$")
	transaction = regexp.MustCompile("^[a-f0-9]{64}$")
)

type Caller struct {
	Username, UID string
	Groups        []string
}

// A marker correlates observations. It is public Pod metadata and has no
// authority outside an independently validated API server admission.
func Marker(accountUID, tx string, preview bool) string {
	if !objectUID.MatchString(accountUID) || !transaction.MatchString(tx) {
		return ""
	}
	role := "controller"
	if preview {
		role = "preview"
	}
	return role + ":" + accountUID + ":" + tx
}

// The two controllers use different kube-system ServiceAccounts in the
// pinned K3s release. A dry run may come from the lab administrator, but
// only for the non-persisted probe name. No credential is read by the gate.
func (u Caller) Authorized(owner, accountUID string, dryRun, probeName bool) bool {
	if !objectUID.MatchString(accountUID) || u.Username == "" || !slices.Contains(u.Groups, "system:authenticated") {
		return false
	}
	var account string
	switch owner {
	case "ReplicaSet":
		account = "replicaset-controller"
	case "StatefulSet":
		account = "statefulset-controller"
	default:
		return false
	}
	if dryRun {
		return probeName && u.Username == "system:admin" && slices.Contains(u.Groups, "system:masters")
	}
	return !probeName && u.Username == "system:serviceaccount:kube-system:"+account && u.UID == accountUID &&
		slices.Contains(u.Groups, "system:serviceaccounts") && slices.Contains(u.Groups, "system:serviceaccounts:kube-system")
}

func ValidIdentities(account, webhook, version string) bool {
	return objectUID.MatchString(account) && objectUID.MatchString(webhook) && account != webhook && version != ""
}
