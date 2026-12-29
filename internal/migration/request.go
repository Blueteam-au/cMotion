package migration

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// A queued command must still refer to the exact owner that was observed
// when it was submitted. An optional ID lets a caller find the receipt even
// if it lost the command's output and another job has since completed.
type moveRequest struct {
	owner, id string
}

// A guarded caller can classify a refusal before a journal entry exists.
// Preserve the CLI error on stderr. Diagnostics stay on the host.
func (r moveRequest) failure(out io.Writer, err error) error {
	if r.owner != "" && errors.Is(err, errPauseBudget) {
		_ = json.NewEncoder(out).Encode(map[string]string{"reason": "PauseBudgetUnavailable"})
	}
	return err
}

func (r moveRequest) validate(command string) error {
	if r == (moveRequest{}) {
		return nil
	}
	node, generation, ok := strings.Cut(r.owner, "/")
	if command != "check" && command != "move" || !ok || !safeName.MatchString(node) || !safeID.MatchString(generation) {
		return errors.New("--if-owner requires NODE/GENERATION and check or move")
	}
	if r.id != "" && (command != "move" || !safeID.MatchString(r.id) || r.id == generation) {
		return errors.New("--transaction-id requires move, --if-owner and a fresh 32-character lowercase hex ID")
	}
	return nil
}

// Called after plan under the same exclusive controller lock as attempt.
func (c *controller) bindRequest(j *Job, r moveRequest) error {
	if r.owner != j.From.Node+"/"+j.From.Generation {
		return errors.New("recorded owner changed since the request was created")
	}
	if r.id == "" {
		return nil
	}
	if c.state.Last != nil && c.state.Last.ID == r.id {
		return errors.New("transaction ID already used by the last decision")
	}
	for _, owner := range c.state.Owners {
		if owner.Generation == r.id {
			return errors.New("transaction ID already in use")
		}
	}
	if _, err := os.Lstat(filepath.Join(c.dir, r.id+".json")); !errors.Is(err, os.ErrNotExist) {
		return errors.New("transaction ID has already been used or cannot be checked")
	}
	j.ID, j.To.Generation = r.id, r.id
	return nil
}

func (c *controller) receipt(id string) (*Job, error) {
	if !safeID.MatchString(id) {
		return nil, errors.New("expected a transaction ID")
	}
	if c.state.Active != nil && c.state.Active.ID == id {
		return nil, errors.New("transaction still active")
	}
	var job Job
	err := read(filepath.Join(c.dir, id+".json"), &job)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if job.ID != id || job.Ended == nil {
		return nil, errors.New("invalid transaction receipt")
	}
	return &job, nil
}
