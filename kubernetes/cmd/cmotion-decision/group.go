package main

import (
	"errors"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

// One decision and one Pod UID cover both tasks. Kubelet starts the
// Memcached member first. Keep a separate execution and write witness
// for the second process, including during rollback.
type group struct {
	Layout, Tx                        string
	Source, Destination               task
	SourceRuntime, DestinationRuntime process
	Rounds                            []layer
	Held, Resumed                     progress
	Before, After                     witness
	RouteVerified, SourceRetired      bool
}

type process struct {
	Layout        string            `json:",omitempty"`
	SystemdCgroup bool              `json:",omitempty"`
	CRI           cristatus.Receipt `json:",omitzero"`
	QoS           string
	Sandbox       string
	PID           int
	Tree          tasktree.Receipt `json:",omitzero"`
}

type groupOwner struct {
	CRI           cristatus.Identity `json:",omitzero"`
	Layout, RunID string
	Task          task
	Writes        int64
}

func (o *groupOwner) matches(g *group) bool {
	if o == nil || g == nil {
		return o == nil && g == nil
	}
	return g.Layout == o.Layout && g.Source == o.Task && g.SourceRuntime.CRI.Identity == o.CRI
}

func (o *groupOwner) continues(g *group) bool {
	return o.matches(g) && (o == nil || o.RunID == g.Before.RunID && o.Writes <= g.Before.Count)
}

func (s state) groupOwner() *groupOwner {
	g := s.Group
	if g == nil {
		return nil
	}
	current, identity := g.Source, g.SourceRuntime.CRI.Identity
	if s.Phase == "Committed" {
		current, identity = g.Destination, g.DestinationRuntime.CRI.Identity
	}
	return &groupOwner{CRI: identity, Layout: g.Layout, Task: current, RunID: g.Before.RunID, Writes: g.Resumed.Count}
}

func together(a, b task, first, second process) bool {
	return a.UID == b.UID && a.Name == b.Name && a.Node == b.Node && a.IP == b.IP && a.IP != "" &&
		first.SystemdCgroup == second.SystemdCgroup && a.QoS == b.QoS && a.QoS == first.QoS && b.QoS == second.QoS &&
		a.Container == "memcached" && b.Container == "redis" && txID.MatchString(b.ID) &&
		a.ID != b.ID && b.Image != "" && first.PID > 1 && second.PID > 1 && first.PID != second.PID &&
		txID.MatchString(first.Sandbox) && first.Sandbox == second.Sandbox
}

func (s state) beginGroup() error {
	g := s.Group
	if g == nil {
		return nil
	}
	if s.Storage != "none" || s.Kind != "Pod" || s.DirectTCP || g.Layout != "regular" && g.Layout != "sidecar" ||
		g.Tx == s.Tx || !txID.MatchString(g.Tx) || !together(s.Source, g.Source, s.SourceRuntime, g.SourceRuntime) ||
		len(g.Rounds) != 0 || g.SourceRetired || g.RouteVerified || g.Destination != (task{}) ||
		g.Held != (progress{}) || g.Resumed != (progress{}) || g.Before != (witness{}) || g.After != (witness{}) {
		return errors.New("invalid two-container source")
	}
	return nil
}

func (s state) checkGroup(n state) error {
	a, g := s.Group, n.Group
	if a == nil && g == nil {
		return nil
	}
	if a == nil || g == nil || a.Layout != g.Layout || g.Tx != a.Tx || g.Source != a.Source ||
		a.SourceRuntime != g.SourceRuntime || s.SourceRuntime != n.SourceRuntime ||
		g.RouteVerified != n.RouteVerified || g.SourceRetired != n.SourceRetired ||
		len(g.Rounds) != len(n.Rounds) || len(g.Rounds) < len(a.Rounds) ||
		!slices.Equal(g.Rounds[:len(a.Rounds)], a.Rounds) {
		return errors.New("changed group identity, route, retirement or transfer")
	}
	for i, r := range g.Rounds {
		if r.Method != "" || r.ParentDigest != "" || r.PageBytes != 0 || r.Layer != n.Rounds[i].Layer || !txID.MatchString(r.Digest) || r.Bytes < 1 {
			return errors.New("missing second container image")
		}
	}
	switch n.Phase {
	case "Holding":
		if g.Held.Count < 1 || !token.MatchString(g.Held.Chain) {
			return errors.New("second client still writing")
		}
	case "Freezing":
		w := g.Before
		if !token.MatchString(w.RunID) || w.RunID == n.Before.RunID || w.Hostname == "" || w.Hostname != n.Before.Hostname ||
			w.Count != g.Held.Count || w.Chain != g.Held.Chain {
			return errors.New("invalid second process witness")
		}
	case "Commit":
		if !together(n.Destination, g.Destination, n.DestinationRuntime, g.DestinationRuntime) ||
			g.Destination.ID == g.Source.ID || g.Destination.Image != g.Source.Image ||
			g.SourceRuntime.Sandbox == g.DestinationRuntime.Sandbox || g.After != g.Before {
			return errors.New("unverified second restore or wrong sandbox")
		}
	case "Activated", "RolledBack":
		if g.Resumed.Count != g.Held.Count+1 || !token.MatchString(g.Resumed.Chain) ||
			g.Resumed.Chain == g.Held.Chain || g.After != g.Before {
			return errors.New("second client did not confirm the next write")
		}
	}
	return nil
}
