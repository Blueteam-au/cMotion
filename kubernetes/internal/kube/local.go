package kube

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
)

// Invoke the real host binary. The cMotion controller re-executes itself as
// the local worker, and both hosts verify that their worker hashes match.
type Local struct {
	Binary, Config string
}

var errPauseBudget = errors.New("controller rejected pause budget")

func (l Local) run(result any, args ...string) error {
	cmd := exec.Command(l.Binary, append([]string{"--config", l.Config}, args...)...)
	cmd.Stderr = os.Stderr
	raw, err := cmd.Output()
	if err != nil {
		var refusal struct{ Reason string }
		if json.Unmarshal(raw, &refusal) == nil && refusal.Reason == "PauseBudgetUnavailable" {
			return errPauseBudget
		}
		return fmt.Errorf("cmotion: %w", err)
	}
	if result == nil {
		return nil
	}
	return json.Unmarshal(raw, result)
}

func (l Local) State() (State, error) {
	var s State
	err := l.run(&s, "status")
	if err == nil && s.Owners == nil {
		err = errors.New("missing owners in cmotion status")
	}
	return s, err
}

func (l Local) Receipt(id string) (*Job, error) {
	var job *Job
	err := l.run(&job, "receipt", id)
	return job, err
}

func (l Local) Execute(m Migration, id string) error {
	s := m.Spec
	if !s.valid() || m.transactionID() != id || (s.Action == "Move" && id == "") {
		return errors.New("invalid cMotion request")
	}
	args := s.arguments(id)
	if s.Action == "Move" {
		// A successful exit alone never establishes who owns the workload.
		return l.run(nil, args...)
	}
	var check struct {
		Ready                    bool
		Workload, Source, Target string
	}
	if err := l.run(&check, args...); err != nil {
		return err
	}
	if !check.Ready || check.Workload != s.Workload || check.Source != s.Source || check.Target != s.Target {
		return errors.New("missing or mismatched cMotion readiness result")
	}
	return nil
}
