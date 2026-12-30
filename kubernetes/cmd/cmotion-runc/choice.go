package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/restoregate"
)

var errChoice = errors.New("unverified or withdrawn restore decision")

func (s spec) guard(id string, t ticket) restoregate.Claim {
	return restoregate.Claim{Tx: t.GuardTx, SourceUID: t.SourceUID, UID: s.uid, ID: id, Sandbox: s.sandbox, Layout: t.Layout}
}

func recordClaim(dir string, c restoregate.Claim) error {
	if !c.Valid() {
		return errChoice
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "claimed", "guard.json"), raw, 0600)
}

// These files are inside the worker's private per-ticket directory,
// created by a single shim. Accept only the canonical complete records.
func readRecord[T any](path string) (T, error) {
	var v, zero T
	info, err := os.Lstat(path)
	if err != nil {
		return zero, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 4096 || info.Mode().Perm() != 0600 {
		return zero, errChoice
	}
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &v) != nil {
		return zero, errChoice
	}
	check, err := json.Marshal(v)
	if err != nil || !bytes.Equal(check, raw) {
		return zero, errChoice
	}
	return v, nil
}

// A fully written file is linked once. Neither the controller nor the
// shim may replace the winning decision, even on a lost acknowledgement.
// A machine reboot loses the private tmpfs and requires intervention.
func decide(dir string, attempt restoregate.Decision) (restoregate.Decision, error) {
	var zero restoregate.Decision
	if !attempt.Matches(attempt.Claim, attempt.Digest) {
		return zero, errChoice
	}
	tmp, err := os.CreateTemp(dir, ".choice-")
	if err != nil {
		return zero, err
	}
	defer os.Remove(tmp.Name())
	data, err := json.Marshal(attempt)
	if err == nil {
		_, err = tmp.Write(data)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err != nil || closeErr != nil {
		return zero, errChoice
	}
	path := filepath.Join(dir, "choice.json")
	if err = os.Link(tmp.Name(), path); err != nil && !os.IsExist(err) {
		return zero, err
	}
	root, err := os.Open(dir)
	if err != nil {
		return zero, err
	}
	defer root.Close()
	if err = root.Sync(); err != nil {
		return zero, err
	}
	winner, err := readRecord[restoregate.Decision](path)
	if err != nil || !winner.Matches(attempt.Claim, attempt.Digest) {
		return zero, errChoice
	}
	return winner, nil
}

// The request is addressed to a single already claimed reservation.
// It cannot prepare a new sandbox or start any process. Withdraw is
// conditional and always returns the actual winner, including a prior grant.
func (r release) choose(base, action string) (restoregate.Decision, error) {
	var zero restoregate.Decision
	if !r.valid() || action != restoregate.Grant && action != restoregate.Withdraw {
		return zero, errChoice
	}
	dir := filepath.Join(base, r.UID)
	claim, err := readRecord[restoregate.Claim](filepath.Join(dir, "claimed", "guard.json"))
	if err != nil || !claim.Valid() || claim.UID != r.UID || claim.ID != r.ID || claim.Tx != r.Tx {
		return zero, errChoice
	}
	claimed, err := os.ReadFile(filepath.Join(dir, "claimed", "id"))
	if err != nil || string(claimed) != r.ID {
		return zero, errChoice
	}
	var t ticket
	raw, err := os.ReadFile(filepath.Join(dir, "ticket.json"))
	if err != nil || json.Unmarshal(raw, &t) != nil || t.validate(t.Target) != nil || t.GuardTx != r.Tx || t.Target.UID != r.UID ||
		t.SourceUID != claim.SourceUID || t.Layout != claim.Layout || checkClaimedLayout(dir, t) != nil {
		return zero, errChoice
	}
	if action == restoregate.Grant {
		seal, err := os.ReadFile(filepath.Join(dir, "digest"))
		if err != nil || string(seal) != r.Digest || verifyCheckpoint(dir, false) != nil {
			return zero, errChoice
		}
	}
	return decide(dir, restoregate.Decision{Claim: claim, Digest: r.Digest, Action: action})
}

// Check both before invoking restore and immediately before allowing
// CONT. A bare digest must never authorize a guarded restore.
func checkChoice(dir string, c restoregate.Claim) error {
	path := filepath.Join(dir, "claimed", "guard.json")
	if c.Tx == "" && absent(path) && absent(filepath.Join(dir, "choice.json")) {
		return nil
	}
	original, err := readRecord[restoregate.Claim](path)
	if err != nil || c != original || !c.Valid() {
		return errChoice
	}
	d, err := readRecord[restoregate.Decision](filepath.Join(dir, "choice.json"))
	if err != nil {
		return err
	}
	if d.Action != restoregate.Grant {
		return errChoice
	}
	digest, err := os.ReadFile(filepath.Join(dir, "digest"))
	if err != nil || !d.Matches(c, string(digest)) {
		return errChoice
	}
	return nil
}
