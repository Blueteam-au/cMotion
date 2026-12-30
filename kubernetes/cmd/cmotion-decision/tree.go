package main

import "github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"

func (s state) checkTree(n state) bool {
	source := s.SourceRuntime.Tree
	if n.SourceRuntime.Tree != source {
		return false
	}
	if source == (tasktree.Receipt{}) {
		return n.Before.AppPID == 0 && n.After.AppPID == 0 && n.DestinationRuntime.Tree == source
	}
	if n.SourceRuntime != s.SourceRuntime || !source.Valid() {
		return false
	}
	if n.Phase == "Freezing" {
		if n.Before.AppPID < 2 || s.Before.AppPID != 0 {
			return false
		}
	} else if n.Before.AppPID != s.Before.AppPID {
		return false
	}
	if n.Phase == "Commit" || n.Phase == "RolledBack" {
		if n.After.AppPID != n.Before.AppPID || n.After.AppPID < 2 || s.After.AppPID != 0 {
			return false
		}
	} else if n.After.AppPID != s.After.AppPID {
		return false
	}
	if n.Phase == "Commit" {
		d := n.DestinationRuntime
		return d.Tree == source && d.PID > 1 && txID.MatchString(d.Sandbox) && d.Sandbox != n.SourceRuntime.Sandbox
	}
	return n.DestinationRuntime == s.DestinationRuntime
}
