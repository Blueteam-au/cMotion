package main

import (
	"reflect"
	"strconv"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// Control records the immediate controller. SubjectUID identifies the
// top-level workload, which can own more than one independent transaction.
type control struct {
	ServiceAccountUID, WebhookUID, WebhookVersion string
	UID, Name, Revision, BudgetUID, Slot          string
}

type peerIdentity struct {
	Task          task
	Owner, RunID  string
	Service, Pool service
}

type peerSample struct {
	Identity peerIdentity
	Count    int64
}

func (a service) distinct(b service) bool {
	return a.IP != "" && a.UID != "" && b.IP != "" && b.UID != "" && a.UID != b.UID && a.IP != b.IP
}

func (s state) pool() service {
	if s.Sibling == nil {
		return service{}
	}
	return s.Sibling.Identity.Pool
}

func (s state) validControl() bool {
	c := s.Control
	if s.SiblingGated != nil || s.SiblingAfter != nil {
		return false
	}
	if s.Kind == "Pod" {
		return c == nil && s.Sibling == nil
	}
	if c == nil || c.Name == "" || c.UID == "" || c.Revision == "" || c.BudgetUID == "" {
		return false
	}
	if s.Kind == "StatefulSet" {
		if c.UID != s.SubjectUID || s.Source.Name != c.Name+"-"+c.Slot || c.Slot == "" {
			return false
		}
	} else if s.Kind != "Deployment" || c.UID == s.SubjectUID {
		return false
	}
	if s.Sibling == nil {
		return s.Kind == "StatefulSet" && c.Slot == "0" || s.Kind == "Deployment" && c.Slot == ""
	}
	if s.Storage != "none" && s.Storage != "nfs" || c.Slot != "0" && c.Slot != "1" {
		return false
	}
	i := s.Sibling.Identity
	p := i.Task
	if s.Kind == "StatefulSet" && p.Name != c.Name+"-"+map[string]string{"0": "1", "1": "0"}[c.Slot] {
		return false
	}
	return s.Sibling.Count > 0 && token.MatchString(i.RunID) && i.Owner == c.UID &&
		p.UID != "" && p.UID != s.Source.UID && p.Name != "" && p.Name != s.Source.Name &&
		txID.MatchString(p.ID) && p.ID != s.Source.ID && p.Image == s.Source.Image && p.QoS == s.Source.QoS &&
		p.Container == s.Source.Container && p.IP != "" && p.IP != s.Source.IP && (p.Node == s.Source.Node || p.Node == s.Target) &&
		i.Pool.distinct(i.Service) && i.Pool.distinct(s.Service) && i.Service.distinct(s.Service)
}

func (s state) checkSibling(n state) bool {
	if !reflect.DeepEqual(s.Control, n.Control) || !reflect.DeepEqual(s.Sibling, n.Sibling) {
		return false
	}
	if s.Sibling == nil {
		return n.SiblingAfter == nil && n.SiblingGated == nil
	}
	peer := s.Sibling.Identity
	if n.Before.RunID == peer.RunID || n.Candidate.UID == peer.Task.UID || n.Destination.ID == peer.Task.ID {
		return false
	}
	later := func(prev, next *peerSample) bool {
		return prev != nil && next != nil && next.Identity == peer && next.Count > prev.Count
	}
	if n.Phase == "Commit" {
		return later(s.Sibling, n.SiblingGated) && n.SiblingAfter == nil
	}
	if !reflect.DeepEqual(s.SiblingGated, n.SiblingGated) {
		return false
	}
	switch n.Phase {
	case "Activated":
		return later(s.SiblingGated, n.SiblingAfter)
	case "RolledBack":
		return later(s.Sibling, n.SiblingAfter)
	}
	return reflect.DeepEqual(s.SiblingAfter, n.SiblingAfter)
}

// A second member may share its controller but never another live process,
// route, slot or write stream. Check the observed peer against the last
// committed owner after either member moves or rolls back.
func (l *ledger) distinctMember(n state) bool {
	for app, o := range l.Owners {
		if app == n.App {
			continue
		}
		if !distinctStorage(n.ShareSource, o.Share) || !n.Service.distinct(o.Service) || o.Task.UID == n.Source.UID || o.Task.ID == n.Source.ID {
			return false
		}
		if o.SubjectUID != n.SubjectUID {
			continue
		}
		if n.Storage != o.Storage || n.Kind != o.Kind || n.Control == nil || o.Control == nil || n.Sibling == nil || n.Control.Slot == o.Control.Slot {
			return false
		}
		c := *n.Control
		c.Slot = o.Control.Slot
		i := n.Sibling.Identity
		if c != *o.Control || i.Task != o.Task || i.Service != o.Service || i.RunID != o.RunID ||
			i.Pool != o.Pool || n.Sibling.Count < o.Writes {
			return false
		}
	}
	return true
}

func (o owner) controls(p plan.PodPlan) bool {
	c := o.Control
	if o.Kind == "Pod" {
		return c == nil && len(p.Owners) == 0 && (o.RestartPolicy == "" || o.RestartPolicy == p.RestartPolicy)
	}
	if c == nil || len(p.Owners) == 0 || p.Owners[0].UID != c.UID || p.Owners[0].Name != c.Name ||
		p.Revision != c.Revision || len(p.Budgets) != 1 || p.Budgets[0].UID != c.BudgetUID {
		return false
	}
	last := p.Owners[len(p.Owners)-1]
	if last.UID != o.SubjectUID || last.Kind != o.Kind {
		return false
	}
	if o.Kind == "StatefulSet" {
		return len(p.Owners) == 1 && p.Ordinal != nil && strconv.Itoa(*p.Ordinal) == c.Slot
	}
	return o.Kind == "Deployment" && len(p.Owners) == 2 && p.Owners[0].Kind == "ReplicaSet"
}
