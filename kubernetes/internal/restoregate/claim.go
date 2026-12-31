// Package restoregate binds the one decision for a waiting OCI create
// to the precise shim reservation and the frozen source checkpoint.
package restoregate

import (
	"regexp"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

const (
	Grant    = "grant"
	Withdraw = "withdraw"
)

var hash = regexp.MustCompile("^[0-9a-f]{64}$")

type Claim struct {
	Tx        string `json:"tx"`
	SourceUID string `json:"sourceUID"`
	UID       string `json:"uid"`
	ID        string `json:"id"`
	Sandbox   string `json:"sandbox"`
	Layout    string `json:"layout"`
}

func (c Claim) Valid() bool {
	return hash.MatchString(c.Tx) && hash.MatchString(c.Layout) &&
		cristatus.Target(c.SourceUID, c.ID) && cristatus.Target(c.UID, c.ID) &&
		c.UID != c.SourceUID && hash.MatchString(c.Sandbox) && c.ID != c.Sandbox
}

func (c Claim) Waiting(p cristatus.PodScope, version string) bool {
	return c.Valid() && p.State == "waiting" && hash.MatchString(p.Endpoint) && version != "" && p.RuntimeVersion == version &&
		p.ID == c.ID && p.UID == c.UID && p.Sandbox == c.Sandbox
}

type Decision struct {
	Claim  Claim  `json:"claim"`
	Digest string `json:"digest"`
	Action string `json:"action"`
}

func (d Decision) Matches(c Claim, digest string) bool {
	return c.Valid() && d.Claim == c && hash.MatchString(digest) && d.Digest == digest &&
		(d.Action == Grant || d.Action == Withdraw)
}

// Observation is a read-only snapshot of an already sealed, private
// reservation. It confers no authority to restore a process. Only the
// durable Decision linked by the worker determines the winner.
type Observation struct {
	Claim  Claim  `json:"claim"`
	Digest string `json:"digest"`
	Winner string `json:"winner"`
}

func (o Observation) Pending(c Claim, digest string) bool {
	return c.Valid() && o.Claim == c && hash.MatchString(digest) && o.Digest == digest && o.Winner == "pending"
}
