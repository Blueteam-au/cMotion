package main

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
)

// A trusted lab coordinator presents API observations to the credential-
// free decision process. The pending request, owner and queue are always
// replaced in the same durable journal.
type request struct {
	Object   nativejob.Object
	Batch    string             `json:",omitempty"`
	Tx       string             `json:",omitempty"`
	Rollback bool               `json:",omitempty"`
	Moves    []nativejob.Result `json:",omitempty"`
}

var errRequest = errors.New("missing, changed or unresolved native request or ownership decision")

func (l *ledger) hasHistory() bool {
	if l.Namespace == "" {
		return false
	}
	if len(l.Current) != 0 && string(l.Current) != "null" {
		return true
	}
	// A first intent can be durable before the first Preparing record.
	if l.Request == nil || !l.Request.Object.Valid() || l.Request.Object.Spec.NamespaceUID != l.Namespace ||
		l.Request.Object.Spec.Action != "Move" || l.Request.Tx != "" || len(l.Request.Moves) != 0 || l.Request.Rollback ||
		len(l.Seen)+len(l.Owners)+len(l.Requests)+len(l.Evacuations) != 0 {
		return false
	}
	l.Current = nil
	return true
}

func (l *ledger) requestTransition(j nativejob.Object, finish bool) (nativejob.Progress, error) {
	var empty nativejob.Progress
	if !j.Valid() || l.Namespace != "" && l.Namespace != j.Spec.NamespaceUID {
		return empty, errRequest
	}
	for _, prior := range l.Requests {
		if prior.Metadata.Name == j.Metadata.Name || prior.Metadata.UID == j.Metadata.UID {
			if !finish || !prior.Same(j) || j.Status == nil || !reflect.DeepEqual(prior.Status, j.Status) {
				return empty, errRequest
			}
			return nativejob.Progress{Status: *j.Status, Confirmed: true}, nil
		}
	}
	if l.Request == nil {
		var s state
		if finish || j.Status != nil || l.active() != nil || l.Current == nil && j.Spec.Action != "Move" ||
			l.Current != nil && (json.Unmarshal(l.Current, &s) != nil || !l.Seen[s.Tx] || s.Namespace != l.Namespace ||
				s.Phase != "Committed" && s.Phase != "RolledBack") {
			return empty, errRequest
		}
		l.Namespace = j.Spec.NamespaceUID
		l.Request = &request{Object: j}
	}
	r := l.Request
	if !j.Same(r.Object) {
		return empty, errRequest
	}
	if !finish {
		s := nativejob.Status{Generation: 1, Phase: "Running"}
		if r.Tx != "" || r.Batch != "" || len(r.Moves) != 0 || r.Rollback ||
			j.Status == nil && r.Object.Status != nil || j.Status != nil && !reflect.DeepEqual(j.Status, &s) {
			return empty, errRequest
		}
		r.Object = j
		return nativejob.Progress{Status: s, Confirmed: j.Status != nil}, nil
	}
	p, err := l.requestResult()
	if err != nil || j.Status == nil {
		return empty, errRequest
	}
	if j.Status.Phase == "Running" {
		return p, nil
	}
	if !reflect.DeepEqual(j.Status, &p.Status) {
		return empty, errRequest
	}
	l.Requests = append(l.Requests, j)
	l.Request = nil
	return nativejob.Progress{Status: p.Status, Confirmed: true}, nil
}

func (r *request) running() bool {
	return r != nil && r.Object.Valid() && r.Object.Status != nil && r.Object.Status.Phase == "Running"
}

func (l *ledger) requestBatch(e evacuation) error {
	r := l.Request
	if r == nil && len(l.Requests) == 0 {
		return nil
	}
	if !r.running() || r.Tx != "" || r.Rollback || r.Batch != "" && r.Batch != e.ID || len(r.Moves) != e.Completed {
		return errRequest
	}
	s := r.Object.Spec
	if s.Action != "Evacuate" || s.NamespaceUID != l.Namespace || e.From != s.Source.Name || e.FromUID != s.Source.UID ||
		e.To != s.Destination.Name || e.ToUID != s.Destination.UID || len(e.Queue) != len(s.Members) ||
		e.RuntimeAtMS <= 0 {
		return errRequest
	}
	seen := map[string]bool{}
	for i, q := range e.Queue {
		m, ok := s.Member(q.SourceUID)
		if !ok || seen[q.SourceUID] {
			return errRequest
		}
		o := l.Owners[q.App]
		if !requestMounts(s, m, o.MountScope, o.Storage) ||
			!requestDisk(s, m, o.Task, o.Publication, i < e.Completed) {
			return errRequest
		}
		seen[q.SourceUID] = true
		if i < e.Completed {
			a := r.Moves[i]
			if a.SourceUID != q.SourceUID || a.DestinationUID != q.DestinationUID || !l.Seen[q.Tx] {
				return errRequest
			}
		} else if l.Owners[q.App].Task.Name != m.Name {
			return errRequest
		}
	}
	r.Batch = e.ID
	return nil
}

func requestMounts(s nativejob.Spec, m nativejob.Member, mounts *mountScope, storage string) bool {
	if m.ClaimUID == "" {
		return storage == "none" && mounts == nil
	}
	if mounts == nil || len(mounts.Workers) != 2 || !txID.MatchString(mounts.Workers[s.Source.Name]) || !txID.MatchString(mounts.Workers[s.Destination.Name]) {
		return false
	}
	a, b := mounts.Volumes[s.Source.Name], mounts.Volumes[s.Destination.Name]
	if a.ClaimUID != m.ClaimUID || a.UID != m.VolumeUID {
		return false
	}
	if m.Disk != (nativejob.DiskScope{}) {
		return storage == "csi" && a == b && a.Name == nativejob.DiskVolume && mounts.Stats == nil &&
			mounts.StageKey == guestDiskStage
	}
	if mounts.StageKey != "" {
		return false
	}
	if m.RetainedVolumeVersion != "" {
		return storage == "local" && mounts.Stats == nil && a == b && a.Name == localproof.Catalog &&
			m.TargetClaimUID == "" && m.TargetVolumeUID == "" && m.RetainedClaimVersion != ""
	}
	if m.TargetClaimUID != "" {
		return storage == "local" && mounts.Stats == nil && b.ClaimUID == m.TargetClaimUID && b.UID == m.TargetVolumeUID
	}
	return storage == "nfs" && a == b && mounts.Stats != nil
}

func (l *ledger) recordRequest(n state) error {
	r := l.Request
	if r == nil && len(l.Requests) == 0 && n.NativeRequest == nil {
		return nil
	}
	if !r.running() || n.NativeRequest == nil || r.Rollback || !n.DirectCRI || n.SourceRoutes == nil {
		return errRequest
	}
	s := r.Object.Spec
	m, ok := s.Member(n.Source.UID)
	if !ok || m.Name != n.Source.Name || n.Namespace != s.NamespaceUID || n.Source.Node != s.Source.Name ||
		n.Target != s.Destination.Name || *n.NativeRequest != (nativejob.Scope{UID: r.Object.Metadata.UID, SourceUID: s.Source.UID,
		DestinationUID: s.Destination.UID, RuntimeClassUID: s.RuntimeClassUID}) {
		return errRequest
	}
	if (m.RetainedVolumeVersion != "") != n.Origin.Local.RetainClaim {
		return errRequest
	}
	if n.Origin.Local.RetainClaim {
		if !n.validImportedLocal() || n.initialPlacement().Version != m.RetainedVolumeVersion ||
			n.PodPreview.Replica[0].Claim.Version != m.RetainedClaimVersion {
			return errRequest
		}
	}
	if !requestMounts(s, m, n.MountScope, n.Storage) || !requestDisk(s, m, n.Source, n.CSISource, false) ||
		n.Storage == "csi" && n.Kind != "StatefulSet" {
		return errRequest
	}
	if n.Storage != "none" {
		// WorkerKey binds a boot and mount namespace in addition to the
		// Node UID. Verify the observed UID and the complete key separately.
		pair := n.MountChecks["Preparing"]
		if len(pair) != 2 || pair[0].Node == pair[1].Node {
			return errRequest
		}
		for _, row := range pair {
			ref := nativejob.Ref{Name: row.Node, UID: row.UID}
			if ref != s.Source && ref != s.Destination || row.WorkerKey() != n.MountScope.Workers[row.Node] {
				return errRequest
			}
		}
	}
	if n.Storage == "nfs" {
		if n.Kind != "StatefulSet" || n.ShareSource == nil || n.ShareSource.Binding.ClaimUID != m.ClaimUID ||
			n.ShareSource.Binding.VolumeUID != m.VolumeUID || n.ShareSource.Binding.Driver != statsDriver {
			return errRequest
		}
	} else if n.ShareSource != nil || n.Storage == "local" && n.Kind != "Pod" {
		return errRequest
	}
	if s.Action == "Move" {
		if l.active() != nil || r.Batch != "" || s.Subject.Kind != n.Kind || s.Subject.UID != n.SubjectUID {
			return errRequest
		}
	} else if e := l.active(); e == nil || e.ID != r.Batch || e.Completed != len(r.Moves) {
		return errRequest
	}
	if n.Phase == "Preparing" {
		if r.Tx != "" || len(r.Moves) >= len(s.Members) {
			return errRequest
		}
		for _, move := range r.Moves {
			if move.SourceUID == n.Source.UID {
				return errRequest
			}
		}
		r.Tx = n.Tx
	}
	if n.Tx == "" || r.Tx != n.Tx {
		return errRequest
	}
	switch n.Phase {
	case "Committed":
		if !n.SourceRetired || !n.RouteVerified || !n.VerificationGated || n.FinalRoutes == nil ||
			n.Before != n.After || !token.MatchString(n.Before.RunID) || n.Resumed.Count != n.Held.Count+1 ||
			n.HoldMs <= 0 || n.DurationMs < n.HoldMs || n.DurationMs > math.MaxInt64/2 {
			return errRequest
		}
		r.Moves = append(r.Moves, nativejob.Result{SourceUID: n.Source.UID, DestinationUID: n.Destination.UID,
			HoldMillis: int64(math.Ceil(n.HoldMs)), DurationMillis: int64(math.Ceil(n.DurationMs))})
		r.Tx = ""
	case "RolledBack":
		r.Rollback = true
		r.Tx = ""
	}
	return nil
}

// Return an intended status only after the atomic owner replacement.
// A separate acknowledgment against the original API object retires it.
func (l *ledger) requestResult() (nativejob.Progress, error) {
	var p nativejob.Progress
	r := l.Request
	if !r.running() || r.Tx != "" || l.active() != nil {
		return p, errRequest
	}
	s := r.Object.Spec
	desired := nativejob.Status{Generation: 1, Phase: "Committed", Completed: len(r.Moves), Moves: slices.Clone(r.Moves), Verified: true, Clear: s.Action == "Evacuate"}
	var current state
	if json.Unmarshal(l.Current, &current) != nil || !l.Seen[current.Tx] || current.NativeRequest == nil ||
		current.NativeRequest.UID != r.Object.Metadata.UID || current.Namespace != s.NamespaceUID {
		return p, errRequest
	}
	if r.Rollback {
		if s.Action != "Move" || current.Phase != "RolledBack" || current.Source.UID != s.Members[0].UID || !current.RouteVerified ||
			current.SourceRetired || len(r.Moves) != 0 {
			return p, errRequest
		}
		desired = nativejob.Status{Generation: 1, Phase: "RolledBack"}
	} else if current.Phase != "Committed" || len(r.Moves) == 0 || current.Destination.UID != r.Moves[len(r.Moves)-1].DestinationUID {
		return p, errRequest
	}
	if !desired.Valid(s) {
		return p, errRequest
	}
	if desired.Clear {
		if len(l.Evacuations) == 0 || r.Batch == "" {
			return p, errRequest
		}
		last := l.Evacuations[len(l.Evacuations)-1]
		if !last.Clear || last.Completed != len(s.Members) || l.requestBatch(last) != nil {
			return p, errRequest
		}
		p.Retained = last.Retained
	}
	expected := map[string]bool{}
	if r.Rollback {
		expected[current.Source.UID] = true
	}
	for _, m := range r.Moves {
		expected[m.DestinationUID] = true
	}
	for _, o := range l.Owners {
		if !expected[o.Task.UID] {
			continue
		}
		if !token.MatchString(o.RunID) || o.Writes < 1 || o.CRI.ID != o.Task.ID || o.CRI.UID != o.Task.UID ||
			!r.Rollback && o.Task.Node != s.Destination.Name || r.Rollback && o.Task.Node != s.Source.Name {
			return p, errRequest
		}
		owner := nativejob.Owner{Ref: nativejob.Ref{Name: o.Task.Name, UID: o.Task.UID}, Containers: map[string]string{o.Task.Container: o.Task.ID}}
		if o.Control != nil {
			owner.ControllerUID = o.Control.UID
		}
		if g := o.Group; g != nil {
			owner.Containers[g.Task.Container] = g.Task.ID
		}
		if o.Publication != nil {
			if p.AttachmentUID != "" || !requestOwnerDisk(s, o, !r.Rollback) {
				return p, errRequest
			}
			p.AttachmentUID = o.Publication.Attachments[0].UID
		}
		if o.LocalPlacement != nil {
			if p.Placement != nil || !s.RetainsLocalClaim() || o.Task.Node != o.LocalPlacement.Node || !o.LocalPlacement.Valid() {
				return p, errRequest
			}
			p.Placement = o.LocalPlacement
		}
		p.Owners = append(p.Owners, owner)
		delete(expected, o.Task.UID)
	}
	if len(expected) != 0 || s.Attached() != (p.AttachmentUID != "") {
		return nativejob.Progress{}, errRequest
	}
	p.Status = desired
	return p, nil
}
