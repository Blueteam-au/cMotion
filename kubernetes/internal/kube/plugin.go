package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

type Requests interface {
	Workloads(context.Context) ([]Workload, error)
	Create(context.Context, Migration) (Migration, error)
	Get(context.Context, string) (Migration, error)
}

type Command struct {
	Action, Name, To, Profile string
	MaxPauseMS                int64
	Wait, DryRun              bool
}

// Resolve every destination from one snapshot before creating anything.
// Keep the same source generation across preflight and execution.
func (c Command) plan(items []Workload) ([]Migration, error) {
	evac := c.Action == "evacuate"
	if !namePattern.MatchString(c.Name) || !evac && c.Action != "move" && c.Action != "check" {
		return nil, errors.New("expected check or move WORKLOAD, or evacuate SOURCE")
	}
	if evac && !c.Wait && !c.DryRun {
		return nil, errors.New("evacuate must wait for each check and move")
	}
	var plan []Migration
	for _, w := range items {
		name, s := w.Metadata.Name, w.Status
		if !evac && name != c.Name {
			continue
		}
		if w.Metadata.Deleted != nil || s.ObservedGeneration != w.Metadata.Generation || s.Owner == "" {
			return nil, fmt.Errorf("%s has no current owner report", name)
		}
		if evac && s.Owner != c.Name {
			continue
		}
		if s.Phase != "Owned" || !slices.Contains(w.Spec.Nodes, s.Owner) {
			return nil, fmt.Errorf("%s cannot move in phase %s", name, s.Phase)
		}
		target := c.To
		if target == "" && len(w.Spec.Nodes) == 2 {
			target = w.Spec.Nodes[0]
			if target == s.Owner {
				target = w.Spec.Nodes[1]
			}
		}
		if !slices.Contains(w.Spec.Nodes, target) || target == s.Owner {
			return nil, fmt.Errorf("%s needs a different allowed destination (--to)", name)
		}
		action := "Move"
		if c.Action == "check" {
			action = "Check"
		}
		spec := Spec{Action: action, Workload: name, Source: s.Owner, SourceGeneration: s.OwnerGeneration, Target: target, Profile: c.Profile, MaxPauseMS: c.MaxPauseMS}
		if !spec.valid() {
			return nil, fmt.Errorf("invalid %s request for %s, check profile, pause budget and owner", c.Action, name)
		}
		plan = append(plan, Migration{
			APIVersion: version, Kind: "Migration", Spec: spec,
			Metadata: Metadata{GenerateName: name + "-", Namespace: w.Metadata.Namespace},
		})
	}
	if len(plan) == 0 {
		return nil, fmt.Errorf("no matching registered workload for %s", c.Name)
	}
	slices.SortFunc(plan, func(a, b Migration) int { return strings.Compare(a.Spec.Workload, b.Spec.Workload) })
	if !evac {
		return plan, nil
	}
	checks := slices.Clone(plan)
	for i := range checks {
		checks[i].Spec.Action = "Check"
	}
	return append(checks, plan...), nil
}

func (c Command) submit(ctx context.Context, api Requests, out io.Writer, req Migration) (Status, error) {
	if err := ctx.Err(); err != nil {
		return Status{}, err
	}
	m, err := api.Create(ctx, req)
	if err != nil {
		return Status{}, fmt.Errorf("create %s for %s: %w (check existing migrations before retrying)", req.Spec.Action, req.Spec.Workload, err)
	}
	if m.Metadata.UID == "" || m.Metadata.Name == "" || m.Spec != req.Spec {
		return Status{}, errors.New("API returned an unexpected request, inspect migrations")
	}
	fmt.Fprintf(out, "%s  %s %s  %s -> %s\n", m.Metadata.Name, m.Spec.Action, m.Spec.Workload, m.Spec.Source, m.Spec.Target)
	if !c.Wait {
		return Status{}, nil
	}
	result, err := wait(ctx, api, m)
	if err == nil {
		fmt.Fprintf(out, "  %s%s\n", result.Reason, result.details())
	}
	return result, err
}

func (c Command) Run(ctx context.Context, api Requests, out io.Writer) error {
	items, err := api.Workloads(ctx)
	if err != nil {
		return err
	}
	plan, err := c.plan(items)
	if err != nil {
		return err
	}
	if c.DryRun {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		if c.Action == "evacuate" {
			return enc.Encode(plan)
		}
		return enc.Encode(plan[0])
	}
	if c.Action != "evacuate" {
		_, err := c.submit(ctx, api, out, plan[0])
		return err
	}
	moved := map[string]Owner{}
	for _, req := range plan {
		s := req.Spec
		result, err := c.submit(ctx, api, out, req)
		if err != nil {
			if s.Action == "Check" {
				return fmt.Errorf("%w\nEvacuation stopped at the %s check. No moves submitted.", err, s.Workload)
			}
			return fmt.Errorf("%w\nEvacuation stopped at %s. Confirmed %d of %d moves. Check current owners before resuming.", err, s.Workload, len(moved), len(plan)/2)
		}
		if s.Action == "Move" {
			moved[s.Workload] = Owner{s.Target, result.TransactionID}
		}
	}
	items, err = api.Workloads(ctx)
	if err != nil {
		return fmt.Errorf("all %d moves committed, could not verify registered owners: %w", len(moved), err)
	}
	for _, w := range items {
		s := w.Status
		if s.Owner == c.Name || s.Owner == "" || s.ObservedGeneration != w.Metadata.Generation || w.Metadata.Deleted != nil {
			return fmt.Errorf("recheck %s before maintenance", w.Metadata.Name)
		}
		if target, ok := moved[w.Metadata.Name]; ok && s.Phase == "Owned" && target == (Owner{s.Owner, s.OwnerGeneration}) {
			delete(moved, w.Metadata.Name)
		}
	}
	if len(moved) > 0 {
		return errors.New("could not confirm every new owner, inspect motionworkloads")
	}
	fmt.Fprintln(out, "Confirmed the new owners of all selected registrations. No Kubernetes nodes were drained.")
	return nil
}

func (s Status) details() string {
	var detail strings.Builder
	if s.PauseMS != nil {
		fmt.Fprintf(&detail, ", hold %d ms", *s.PauseMS)
	} else if s.Phase == "Failed" && s.EstimatedPauseMS > 0 {
		fmt.Fprintf(&detail, ", estimated pause %d ms on pass %d", s.EstimatedPauseMS, s.Rounds)
	}
	if s.PauseOutcome != "" {
		fmt.Fprintf(&detail, ", %s", s.PauseOutcome)
	}
	if s.PauseLimitMS > 0 {
		fmt.Fprintf(&detail, " (limit %d ms)", s.PauseLimitMS)
	}
	if s.Reason == "PreCopyStalled" && s.Rounds > 0 && s.TargetDeltaMS > 0 {
		fmt.Fprintf(&detail, ", residual transfer %d ms (target %d ms)", s.DeltaMS, s.TargetDeltaMS)
	}
	if s.GuardPhase != "" {
		fmt.Fprintf(&detail, ", guard recovered from %s", s.GuardPhase)
	}
	return detail.String()
}

func wait(ctx context.Context, api Requests, m Migration) (Status, error) {
	name, uid := m.Metadata.Name, m.Metadata.UID
	var guardDeadline time.Time
	for {
		if s := m.Status; s != nil && s.ObservedGeneration == m.Metadata.Generation {
			switch s.Phase {
			case "Succeeded":
				if m.Spec.Action == "Move" && (s.Reason != "Committed" || s.TransactionID != m.transactionID()) ||
					m.Spec.Action == "Check" && s.Reason != "Checked" {
					return Status{}, fmt.Errorf("%s has an inconsistent result", name)
				}
				return *s, nil
			case "Running":
			default:
				// Give the existing host guard its three-minute recovery
				// window. The client can never initiate or repeat recovery.
				armed := s.Phase == "RecoveryRequired" && s.Reason == "GuardArmed" && s.TransactionID == m.transactionID()
				if armed && guardDeadline.IsZero() {
					guardDeadline = time.Now().Add(3 * time.Minute)
				}
				if !armed || time.Now().After(guardDeadline) {
					return Status{}, fmt.Errorf("%s %s (%s%s), inspect the controller before retrying", name, s.Phase, s.Reason, s.details())
				}
			}
		}
		select {
		case <-ctx.Done():
			return Status{}, fmt.Errorf("stopped waiting for %s, request may still run: %w", name, ctx.Err())
		case <-time.After(time.Second):
		}
		next, err := api.Get(ctx, name)
		if err != nil {
			return Status{}, fmt.Errorf("cannot read %s, request may still run: %w", name, err)
		}
		if next.Metadata.UID != uid || next.Spec != m.Spec {
			return Status{}, fmt.Errorf("%s was replaced or changed", name)
		}
		m = next
	}
}
