package kube

import (
	"context"
	"errors"
	"slices"
	"time"
)

type Resources interface {
	Workloads(context.Context) ([]Workload, error)
	Migrations(context.Context) ([]Migration, error)
	Publish(context.Context, Workload, WorkloadStatus) (Workload, error)
	SetStatus(context.Context, Migration, Status) (Migration, error)
}

type Controller interface {
	State() (State, error)
	Receipt(string) (*Job, error)
	Execute(Migration, string) error
}

type Operator struct {
	API        Resources
	Controller Controller
	Allowed    []string
}

func (op *Operator) workloadStatus(w Workload, state State) WorkloadStatus {
	name := w.Metadata.Name
	s := WorkloadStatus{ObservedGeneration: w.Metadata.Generation}
	owner, ok := state.Owners[name]
	switch {
	case !slices.Contains(op.Allowed, name):
		s.Phase = "Disabled"
		return s
	case !ok:
		s.Phase = "Unmanaged"
		return s
	case state.Active != nil && state.Active.Workload == name:
		s.Phase = "Busy"
	case state.Stopped[name]:
		s.Phase = "Stopped"
	case !slices.Contains(w.Spec.Nodes, owner.Node):
		s.Phase = "OutsidePolicy"
	default:
		s.Phase = "Owned"
	}
	s.Owner, s.OwnerGeneration = owner.Node, owner.Generation
	return s
}

func (op *Operator) publish(ctx context.Context, state State) (map[string]Workload, error) {
	items, err := op.API.Workloads(ctx)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]Workload, len(items))
	for _, w := range items {
		if w.Metadata.Deleted != nil {
			continue
		}
		next := op.workloadStatus(w, state)
		if w.Status != next {
			w, err = op.API.Publish(ctx, w, next)
			if err != nil {
				return nil, err
			}
		}
		byName[w.Metadata.Name] = w
	}
	return byName, nil
}

func refusal(m Migration, w Workload) string {
	s := m.Spec
	switch {
	case !s.valid() || m.Metadata.Generation != 1 || m.Metadata.UID == "" || m.Metadata.Created == nil:
		return "InvalidRequest"
	case time.Since(*m.Metadata.Created) > 10*time.Minute:
		return "Expired"
	case w.Metadata.Name != s.Workload || w.Status.Phase == "Disabled" ||
		!slices.Contains(w.Spec.Nodes, s.Source) || !slices.Contains(w.Spec.Nodes, s.Target):
		return "NotAllowed"
	case w.Status.Phase != "Owned":
		return "NotRunning"
	case w.Status.Owner != s.Source || w.Status.OwnerGeneration != s.SourceGeneration:
		return "OwnerChanged"
	default:
		return ""
	}
}

func (m Migration) matches(j *Job) bool {
	id := m.transactionID()
	return id != "" && j != nil && j.ID == id && j.Workload == m.Spec.Workload &&
		j.From == (Owner{m.Spec.Source, m.Spec.SourceGeneration}) && j.To == (Owner{m.Spec.Target, id})
}

func (s *Status) recordRounds(j *Job) string {
	s.PauseLimitMS = j.Policy.MaxPauseMS
	s.TargetDeltaMS = j.Policy.TargetDeltaMS
	s.Rounds = len(j.Rounds)
	if s.Rounds == 0 {
		return ""
	}
	last := j.Rounds[s.Rounds-1]
	s.DeltaMS = last.DeltaMS
	s.EstimatedPauseMS = last.EstimatedPauseMS
	return last.Decision
}

func progress(m Migration, j *Job) (Status, bool) {
	if !m.matches(j) {
		return Status{}, false
	}
	s := *m.Status
	s.recordRounds(j)
	switch j.Phase {
	case "preparing":
		s.Reason = "PreCopying"
	case "holding", "stopping", "stopped":
		s.Reason = "Holding"
	case "restoring", "staged":
		s.Reason = "Restoring"
	case "committing", "cleaning":
		s.Reason = "Committing"
	case "reverting", "unholding":
		s.Reason = "Reverting"
	}
	return s, s != *m.Status
}

// Keep all API traffic off the synchronous handoff path. A delayed poll
// may miss a phase. Only the durable journal can confirm completion.
func (op *Operator) move(ctx context.Context, claim Migration) (Migration, error) {
	done := make(chan error, 1)
	go func() { done <- op.Controller.Execute(claim, claim.transactionID()) }()
	current := claim
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			return current, err
		case <-ctx.Done():
			return current, <-done
		case <-tick.C:
			state, err := op.Controller.State()
			if err != nil {
				continue
			}
			if s, changed := progress(current, state.Active); changed {
				next, err := op.API.SetStatus(ctx, current, s)
				if err == nil && next.Metadata.UID == claim.Metadata.UID && next.Spec == claim.Spec &&
					next.Status != nil && *next.Status == s {
					current = next
				}
			}
		}
	}
}

// Reconciliation of claimed requests is read-only on the host. A missing
// acknowledgement, including a lost claim reply, never authorizes a retry.
func (op *Operator) outcome(m Migration, state State) (Status, error) {
	id := m.transactionID()
	result := Status{ObservedGeneration: m.Metadata.Generation, Phase: "Unknown", Reason: "NoMatchingReceipt", TransactionID: id}
	if id == "" || m.Status == nil || m.Status.TransactionID != id {
		return result, nil
	}
	if state.Active != nil && state.Active.ID == id {
		if !m.matches(state.Active) {
			return result, nil
		}
		result.Phase, result.Reason = "RecoveryRequired", "ActiveTransaction"
		if state.Active.Policy.AutoRecover {
			result.Reason = "GuardArmed"
		}
		result.recordRounds(state.Active)
		return result, nil
	}
	job := state.Last
	if job == nil || job.ID != id {
		var err error
		job, err = op.Controller.Receipt(id)
		if err != nil {
			return Status{}, err
		}
	}
	if job == nil {
		result.Reason = "NoReceipt"
		return result, nil
	}
	if !m.matches(job) || job.Ended.IsZero() {
		return result, nil
	}
	decision := result.recordRounds(job)
	switch {
	case job.ColdRecovery:
		result.Phase, result.Reason = "Failed", "ColdRecovery"
	case job.Phase == "committed":
		result.Phase, result.Reason = "Succeeded", "Committed"
	case job.Phase == "rolled-back":
		result.Phase, result.Reason = "Failed", "RolledBack"
		switch decision {
		case "stalled", "round-limit", "timeout":
			result.Reason = "PreCopyStalled"
		case "pressure":
			result.Reason = "ApplicationPressure"
		case "readiness-failed":
			result.Reason = "ReadinessFailed"
		}
	default:
		return result, nil
	}
	if pause, ok := job.DurationMS["holdToActivate"]; ok {
		result.PauseMS = &pause
	}
	// Ownership and the interruption target are independent. In particular,
	// a long hold must never turn a commit into a retryable failure.
	result.PauseOutcome = job.Downtime.Outcome
	result.GuardPhase = job.GuardPhase
	return result, nil
}

func (op *Operator) submit(ctx context.Context, m Migration, w Workload) error {
	status := Status{Phase: "Running", Reason: "Claimed", TransactionID: m.transactionID(), ObservedGeneration: m.Metadata.Generation}
	claimed, err := op.API.SetStatus(ctx, m, status)
	if err != nil {
		return err
	}
	if claimed.Metadata.UID != m.Metadata.UID || claimed.Metadata.Generation != m.Metadata.Generation ||
		claimed.Metadata.Deleted != nil || claimed.Spec != m.Spec || claimed.Status == nil || *claimed.Status != status {
		return errors.New("API did not confirm the exact migration claim")
	}
	// The controller owns its own timeout and rollback. The cluster is never
	// on the path between holding traffic and recording the new owner.
	if m.Spec.Action == "Check" {
		err = op.Controller.Execute(claimed, "")
		status.Phase, status.Reason = "Succeeded", "Checked"
		if err != nil {
			status.Phase, status.Reason = "Failed", "CheckFailed"
			if errors.Is(err, errPauseBudget) {
				status.Reason = "PauseBudgetUnavailable"
			}
		}
	} else {
		// The resource version pins the exact registration and policy that
		// were admitted. A change or deletion during the claim blocks launch.
		busy := w.Status
		busy.Phase = "Busy"
		if _, err := op.API.Publish(ctx, w, busy); err != nil {
			status.Phase, status.Reason = "Failed", "RegistrationNotConfirmed"
			_, err = op.API.SetStatus(ctx, claimed, status)
			return err
		}
		claimed, err = op.move(ctx, claimed)
		state, stateErr := op.Controller.State()
		if stateErr != nil {
			return stateErr
		}
		if _, syncErr := op.publish(ctx, state); syncErr != nil {
			return syncErr
		}
		result, readErr := op.outcome(claimed, state)
		if readErr != nil {
			return readErr
		}
		status = result
		if err != nil && status.Reason == "NoReceipt" && state.Active == nil {
			status.Phase, status.Reason = "Failed", "MoveFailed"
			if errors.Is(err, errPauseBudget) {
				status.Reason = "PauseBudgetUnavailable"
			}
		}
	}
	_, err = op.API.SetStatus(ctx, claimed, status)
	return err
}

func (m Migration) needsReconciliation(state State) bool {
	switch m.Status.Phase {
	case "Running", "RecoveryRequired":
		return true
	case "Unknown":
		// A surviving controller may publish its first journal entry after
		// the replacement operator's first pass. Do not replay the command.
		return m.Status.Reason == "NoReceipt" && (m.matches(state.Active) || m.matches(state.Last))
	default:
		return false
	}
}

// Sync refreshes registrations, reconciles outstanding claims, and submits
// at most one new request. A fresh snapshot precedes each new command.
func (op *Operator) Sync(ctx context.Context) error {
	state, err := op.Controller.State()
	if err != nil {
		return err
	}
	registered, err := op.publish(ctx, state)
	if err != nil {
		return err
	}
	items, err := op.API.Migrations(ctx)
	if err != nil {
		return err
	}
	var pending *Migration
	for i := range items {
		m := &items[i]
		if m.Metadata.Deleted != nil {
			continue
		}
		if m.Status != nil {
			if !m.needsReconciliation(state) {
				continue
			}
			result, err := op.outcome(*m, state)
			if err != nil {
				return err
			}
			if result != *m.Status {
				if _, err := op.API.SetStatus(ctx, *m, result); err != nil {
					return err
				}
			}
			continue
		}
		if state.Active != nil {
			continue
		}
		if reason := refusal(*m, registered[m.Spec.Workload]); reason != "" {
			_, err := op.API.SetStatus(ctx, *m, Status{ObservedGeneration: m.Metadata.Generation, Phase: "Failed", Reason: reason})
			if err != nil {
				return err
			}
			continue
		}
		if pending == nil || m.Metadata.Created.Before(*pending.Metadata.Created) {
			pending = m
		}
	}
	if pending == nil {
		return nil
	}
	return op.submit(ctx, *pending, registered[pending.Spec.Workload])
}
