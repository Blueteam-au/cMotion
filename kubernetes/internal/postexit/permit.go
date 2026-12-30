// Package postexit describes an explicit terminal operation in the private
// restart experiment. This is never a migration or a recovery mechanism.
package postexit

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
)

const (
	Action   = "start-empty-catalog-after-exit"
	Lifetime = int64(90)
	Image    = "docker.io/library/redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2"
)

// Evidence contains only identifiers and observations of the old process.
// The trusted supervisor must verify the route, gate and actual exit.
type Evidence struct {
	Action           string `json:"action"`
	NamespaceUID     string `json:"namespaceUID"`
	ServiceUID       string `json:"serviceUID"`
	SourceUID        string `json:"sourceUID"`
	UID              string `json:"uid"`
	Name             string `json:"name"`
	Tx               string `json:"tx"`
	ID               string `json:"id"`
	Sandbox          string `json:"sandbox"`
	Digest           string `json:"digest"`
	StartedAt        int64  `json:"startedAt,string"`
	FinishedAt       int64  `json:"finishedAt,string"`
	Status           string `json:"status"`
	VerifiedLogs     bool   `json:"verifiedLogs"`
	RetryRefused     bool   `json:"retryRefused"`
	GateClosed       bool   `json:"gateClosed"`
	ServiceWithdrawn bool   `json:"serviceWithdrawn"`
}

type Permit struct {
	Evidence Evidence `json:"evidence"`
	Issued   int64    `json:"issued"`
	Expires  int64    `json:"expires"`
}

var ErrPermit = errors.New("missing or invalid terminal catalog exit evidence")

func (e Evidence) Valid() bool {
	return e.Action == Action && e.Status == "CONTAINER_EXITED/0" && e.VerifiedLogs && e.RetryRefused &&
		e.GateClosed && e.ServiceWithdrawn && e.StartedAt > 0 && e.FinishedAt > e.StartedAt &&
		cristatus.Target(e.UID, e.ID) && cristatus.Target(e.NamespaceUID, e.Tx) &&
		cristatus.Target(e.SourceUID, e.Sandbox) && cristatus.Target(e.ServiceUID, e.Digest) &&
		e.Name == "copy-"+e.Tx[:12] && e.ID != e.Sandbox && e.UID != e.SourceUID &&
		e.UID != e.NamespaceUID && e.UID != e.ServiceUID && e.SourceUID != e.ServiceUID &&
		e.NamespaceUID != e.ServiceUID && e.NamespaceUID != e.SourceUID
}

func (p Permit) Valid(now int64) bool {
	return p.Evidence.Valid() && p.Issued > 0 && p.Issued <= now && p.Expires == p.Issued+Lifetime &&
		now < p.Expires && p.Evidence.FinishedAt/1e9 <= p.Issued+2 &&
		p.Evidence.FinishedAt/1e9 >= p.Issued-Lifetime
}

// Both inputs have fixed keys. Refuse unknown, duplicate and case-folded
// keys, nulls, missing observations and trailing data.
func Decode[T Evidence | Permit](data []byte) (T, error) {
	var result T
	if len(data) == 0 || len(data) > 4096 {
		return result, ErrPermit
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&result); err != nil || d.Decode(new(any)) != io.EOF {
		return result, ErrPermit
	}
	// The producer emits compact canonical Go JSON, including field order.
	canonical, err := json.Marshal(result)
	if err != nil || strings.TrimSpace(string(data)) != string(canonical) {
		return result, ErrPermit
	}
	return result, nil
}
