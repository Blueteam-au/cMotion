package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

var errComparison = errors.New("incomplete or incompatible execution observations")

func qualified(r cristatus.Receipt, now time.Time) bool {
	o := r.OCI
	return r.Valid() && o.Fresh(now) && o.ExecutionLayout && o.NonRoot && o.SandboxLayout &&
		!o.IDMappings && o.CgroupDriver != "unknown" && o.ImageSource != "unverified" &&
		r.Attempt == 0 && r.SandboxAttempt == 0 && ocistatus.Pinned(r.Image) &&
		(r.Handler == "" || r.Handler == "runc" || r.Handler == "cmotion")
}

// Accept exactly one private observation from stdin. Names may change,
// but never compare against an unpinned or merely name-selected source.
func (r request) priorExecution(in io.Reader, now time.Time) (cristatus.Receipt, error) {
	const limit = 16384
	raw, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil || len(raw) > limit {
		return cristatus.Receipt{}, errComparison
	}
	rows, err := cristatus.Read(bytes.NewReader(raw))
	if err != nil || len(rows) != 1 || rows[0].UID != r.sourceUID || rows[0].ID != r.sourceID ||
		!qualified(rows[0], now) {
		return cristatus.Receipt{}, errComparison
	}
	return rows[0], nil
}

// This is a read-only comparison, not a migration decision. CRIU preserves
// this layout, but equality alone cannot prove memory or write continuity.
func compareExecution(out io.Writer, prior, current cristatus.Receipt, now time.Time) error {
	a, b := prior.OCI, current.OCI
	facts := a.Facts
	// A tag can become a digest only for the very same observed image.
	if facts.ImageSource == "tag" && b.ImageSource == "digest" {
		facts.ImageSource = "digest"
	}
	if !qualified(prior, now) || !qualified(current, now) || prior.Namespace != current.Namespace ||
		prior.Container != current.Container || prior.Image != current.Image ||
		prior.RuntimeVersion != current.RuntimeVersion || prior.UID == current.UID ||
		prior.ID == current.ID || prior.Sandbox == current.Sandbox ||
		prior.ID == current.Sandbox || prior.Sandbox == current.ID || prior.StartedAt >= current.StartedAt ||
		a.ObservedAtMS > b.ObservedAtMS || a.AccountKey != b.AccountKey || a.MountKey != b.MountKey ||
		facts != b.Facts {
		return errComparison
	}
	if a.ExecutionKey != b.ExecutionKey {
		return errors.New("process layout differs from the selected source")
	}
	return json.NewEncoder(out).Encode(map[string]string{
		"processLayout": "match", "applicationContinuity": "unverified",
	})
}
