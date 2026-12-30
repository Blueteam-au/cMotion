package main

import (
	"encoding/json"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/postexit"
)

// sealExit ends the entire disposable trial. The owner in the sealed
// ledger is now historical. No new moves, retry or recovery can use it.
func (l *ledger) sealExit(e postexit.Evidence, now int64) error {
	var current state
	if !postexit.Enabled || !e.Valid() || l.Namespace != e.NamespaceUID || !l.Seen[e.Tx] ||
		len(l.Evacuations) == 0 || l.active() != nil || json.Unmarshal(l.Current, &current) != nil ||
		current.Phase != "Committed" || !l.Seen[current.Tx] || current.Namespace != l.Namespace {
		return postexit.ErrPermit
	}
	last := l.Evacuations[len(l.Evacuations)-1]
	if last.From != "worker-b" || last.To != "worker-a" || len(last.Queue) != 4 || last.Completed != len(last.Queue) ||
		last.Next != "" || last.Queue[0] != (member{App: "solo", SourceUID: e.SourceUID, DestinationUID: e.UID, Tx: e.Tx}) ||
		current.Tx != last.Queue[last.Completed-1].Tx {
		return postexit.ErrPermit
	}
	for i, m := range last.Queue {
		o := l.Owners[m.App]
		if m.App != [4]string{"solo", "memory", "web", "store"}[i] || !l.Seen[m.Tx] ||
			m.DestinationUID == "" || m.DestinationUID != o.Task.UID || o.Task.Node != last.To {
			return postexit.ErrPermit
		}
	}
	o := l.Owners["solo"]
	c := o.CRI
	if o.Kind != "Pod" || o.RestartPolicy != "Always" || o.Storage != "none" || o.SystemdCgroup ||
		o.Group != nil || o.Control != nil || o.PodRuntimeClass == nil || o.PodRuntimeClass.Name != "cmotion" ||
		o.CatalogDigest != e.Digest || o.SubjectUID != e.SourceUID || o.Origin.UID == "" || o.Origin.Hostname != "inventory-cache" ||
		o.Origin.RunID != o.RunID || !token.MatchString(o.RunID) || !txID.MatchString(o.Origin.ResidentSHA256) ||
		o.Writes < 1 || o.Origin.ServiceUID != e.ServiceUID || o.Service.UID != e.ServiceUID || o.Routes == nil ||
		o.Routes.Dedicated.UID != e.ServiceUID || !c.Valid() || c.UID != e.UID || c.ID != e.ID || c.Name != e.Name ||
		c.Container != "catalog" || c.Namespace != "motion-runtime" || c.Handler != "cmotion" || c.Attempt != 0 ||
		c.SandboxAttempt != 0 || c.Sandbox != e.Sandbox || c.StartedAt != e.StartedAt || c.Image != postexit.Image ||
		o.Task != (task{UID: c.UID, ID: c.ID, Node: last.To, Name: c.Name, Image: c.Image, IP: c.IP, Container: c.Container, QoS: "Burstable"}) {
		return postexit.ErrPermit
	}
	p := postexit.Permit{Evidence: e, Issued: now, Expires: now + postexit.Lifetime}
	if l.PostExit != nil {
		// A lost reply can return the exact same permit, never renew it.
		p = *l.PostExit
	}
	if !p.Valid(now) || p.Evidence != e {
		return postexit.ErrPermit
	}
	l.PostExit = &p
	return nil
}
