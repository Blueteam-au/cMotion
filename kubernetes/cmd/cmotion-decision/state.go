package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
)

var (
	txID  = regexp.MustCompile("^[a-f0-9]{64}$")
	token = regexp.MustCompile("^[a-f0-9]{40}$")
)

type task struct{ UID, ID, Node, Name, Image, IP, Container string }
type service struct{ UID, IP string }
type witness struct {
	RunID, Chain, StorageSHA256, Hostname string
	Count, FD, Offset                     int64
}
type progress struct {
	Count int64
	Chain string
}
type layer struct {
	Layer, Digest string
	Bytes         int64
}
type state struct {
	App, Kind, Namespace, SubjectUID, Tx, Phase, Target, Storage   string
	Source, Destination                                            task
	Service                                                        service
	Candidate                                                      struct{ UID, Name, ID string }
	Before, After                                                  witness
	Held, Resumed                                                  progress
	Rounds                                                         []layer
	DiskCopies                                                     []struct{ Receipt struct{ Tx, Round string } }
	VerificationGated, RouteVerified, SourceRetired, StorageFenced bool
	Binding                                                        json.RawMessage
	DurationMs                                                     float64
	StorageCandidate                                               string
	CSISource, CSIDetached, CSITarget                              *csifence.Observation
}

func (s state) evictFirst() bool { return s.Kind != "Pod" || s.Storage == "local" }

// next is intentionally asymmetric. A successfully evicted process can no
// longer be thawed. An unknown API result never counts as a denied eviction.
func (s state) next() []string {
	switch s.Phase {
	case "Preparing":
		return []string{"Copying"}
	case "Copying":
		if len(s.Rounds) == 1 {
			return []string{"Copying"}
		}
		if s.evictFirst() {
			return []string{"Prepared"}
		}
		return []string{"Reserved"}
	case "Reserved":
		return []string{"SandboxReady"}
	case "SandboxReady":
		if s.evictFirst() {
			return []string{"Restoring"}
		}
		return []string{"Prepared"}
	case "Prepared":
		return []string{"Holding"}
	case "Holding":
		return []string{"Freezing"}
	case "Freezing":
		return []string{"Paused"}
	case "Paused":
		return []string{"Frozen", "RollingBack"}
	case "Frozen":
		if s.evictFirst() {
			return []string{"Evicting", "RollingBack"}
		}
		return []string{"Restoring", "RollingBack"}
	case "Evicting":
		return []string{"Evicted", "EvictionDenied"}
	case "EvictionDenied":
		return []string{"RollingBack"}
	case "RollingBack":
		return []string{"RolledBack"}
	case "Evicted":
		switch s.Storage {
		case "local":
			return []string{"RevokingLocal"}
		case "nfs":
			return []string{"ReleasingStorage"}
		case "csi":
			return []string{"AwaitingDetach"}
		}
		return []string{"Reserved"}
	case "RevokingLocal":
		return []string{"LocalRevoked"}
	case "LocalRevoked":
		return []string{"ActivatingLocal"}
	case "ReleasingStorage":
		return []string{"StorageStopped"}
	case "StorageStopped":
		return []string{"StartingStorage"}
	case "AwaitingDetach":
		return []string{"Detached"}
	case "Detached":
		return []string{"AllowingAttach"}
	case "ActivatingLocal", "StartingStorage", "AllowingAttach":
		return []string{"ReleasedStorage"}
	case "ReleasedStorage":
		return []string{"Reserved"}
	case "Restoring":
		return []string{"Commit"}
	case "Commit":
		return []string{"Publishing"}
	case "Publishing":
		return []string{"Activated"}
	case "Activated":
		return []string{"Committed"}
	}
	return nil
}

// Resume only at documented, durable boundaries. All live fences must be
// checked again by the driver before performing the returned instruction.
func (s state) recovery() (string, error) {
	switch s.Phase {
	case "Paused", "Frozen", "EvictionDenied":
		return "rollback", nil
	case "Evicted", "StorageStopped", "LocalRevoked", "AwaitingDetach", "Detached":
		return "complete-eviction", nil
	case "Commit":
		return "publish", nil
	case "Committed", "RolledBack":
		return "done", nil
	}
	return "", fmt.Errorf("ambiguous phase %q, keep traffic held", s.Phase)
}

func (s state) start() error {
	if s.Phase != "Preparing" || !txID.MatchString(s.Tx) || s.App == "" || s.SubjectUID == "" || s.Namespace == "" ||
		s.Service.UID == "" || s.Service.IP == "" || !txID.MatchString(s.Source.ID) || s.Source.UID == "" || s.Source.Name == "" ||
		s.Source.Image == "" || s.Source.Node == "" || s.Target == "" || s.Target == s.Source.Node || len(s.Rounds) > 0 ||
		s.RouteVerified || s.SourceRetired || s.StorageFenced || s.VerificationGated || s.Candidate.UID != "" || s.Destination.UID != "" ||
		!slices.Contains([]string{"Pod", "StatefulSet", "Deployment"}, s.Kind) ||
		!slices.Contains([]string{"none", "local", "nfs", "csi"}, s.Storage) || (s.Storage == "local" && s.Kind != "Pod") ||
		((s.Storage == "nfs" || s.Storage == "csi") && s.Kind != "StatefulSet") || s.Storage != "none" && (len(s.Binding) == 0 || s.Binding[0] != '{') {
		return errors.New("invalid transaction identity, storage or source")
	}
	if s.Kind == "Pod" && s.Source.UID != s.SubjectUID {
		return errors.New("wrong standalone subject")
	}
	if s.CSIDetached != nil || s.CSITarget != nil || s.StorageCandidate != "" || (s.CSISource != nil) != (s.Storage == "csi") {
		return errors.New("unexpected initial storage evidence")
	}
	if s.Storage == "csi" {
		var b csifence.Binding
		if err := json.Unmarshal(s.Binding, &b); err != nil {
			return err
		}
		return s.CSISource.Published(b, s.Source.Node, s.Target, s.Source.UID)
	}
	return nil
}

func (s state) checkCSI(n state) error {
	if !reflect.DeepEqual(n.CSISource, s.CSISource) ||
		n.Phase != "Detached" && !reflect.DeepEqual(n.CSIDetached, s.CSIDetached) ||
		n.Phase != "Restoring" && !reflect.DeepEqual(n.CSITarget, s.CSITarget) {
		return errors.New("CSI evidence changed outside a verified transition")
	}
	if s.Storage != "csi" {
		if n.CSIDetached != nil || n.CSITarget != nil {
			return errors.New("unexpected CSI evidence")
		}
		return nil
	}
	if n.Phase == "AwaitingDetach" {
		if !n.SourceRetired || n.StorageCandidate == "" || n.StorageCandidate == s.Source.UID {
			return errors.New("CSI release needs a retired source and a new gated candidate")
		}
	} else if n.StorageCandidate != s.StorageCandidate {
		return errors.New("CSI reservation changed")
	}
	switch n.Phase {
	case "Detached":
		return n.CSIDetached.Detached(s.CSISource, s.Source.Node, s.Target, n.StorageCandidate)
	case "Reserved":
		if n.Candidate.UID != s.StorageCandidate {
			return errors.New("unexpected CSI claimant")
		}
	case "Restoring":
		return n.CSITarget.Reattached(s.CSISource, s.CSIDetached, s.Source.Node, s.Target, s.StorageCandidate)
	}
	return nil
}

func (s state) advance(n state) error {
	if s.Tx != n.Tx || s.Source != n.Source || s.Target != n.Target || s.Service != n.Service ||
		s.Namespace != n.Namespace || s.App != n.App || s.Kind != n.Kind || s.SubjectUID != n.SubjectUID || s.Storage != n.Storage ||
		n.DurationMs < s.DurationMs || !slices.Contains(s.next(), n.Phase) {
		return fmt.Errorf("rejected transition %s to %s or changed transaction identity", s.Phase, n.Phase)
	}
	if err := s.checkCSI(n); err != nil {
		return err
	}
	if n.StorageFenced != s.StorageFenced && (n.Phase != "ReleasedStorage" || !n.StorageFenced) ||
		n.SourceRetired != s.SourceRetired && (!n.SourceRetired || s.Phase != "Evicted" && n.Phase != "Committed") ||
		n.RouteVerified != s.RouteVerified && (!n.RouteVerified || n.Phase != "Activated" && n.Phase != "RolledBack") ||
		n.VerificationGated != s.VerificationGated && (!n.VerificationGated || n.Phase != "Commit") {
		return errors.New("premature or withdrawn fence evidence")
	}
	copies := len(s.Rounds)
	if n.Phase == "Copying" || n.Phase == "Frozen" {
		copies++
	}
	if copies > 3 || len(n.Rounds) != copies || !slices.Equal(s.Rounds, n.Rounds[:len(s.Rounds)]) {
		return errors.New("inconsistent copy history")
	}
	if n.Storage == "local" && len(n.DiskCopies) != copies {
		return errors.New("missing local replica delta")
	}
	for i, r := range n.Rounds {
		if r.Layer != []string{"initial", "delta", "final"}[i] || !txID.MatchString(r.Digest) || r.Bytes <= 0 {
			return errors.New("unverified memory layer")
		}
		if n.Storage == "local" {
			d := n.DiskCopies[i].Receipt
			if d.Tx != n.Tx || d.Round != r.Layer {
				return errors.New("foreign local receipt")
			}
		}
	}
	if s.Candidate.UID != "" && (s.Candidate.UID != n.Candidate.UID || s.Candidate.Name != n.Candidate.Name ||
		s.Candidate.ID != "" && n.Candidate.ID != s.Candidate.ID) {
		return errors.New("reserved Pod changed")
	}
	switch n.Phase {
	case "Reserved":
		if n.Candidate.UID == "" || n.Candidate.UID == s.Source.UID || n.Candidate.Name == "" ||
			n.Kind == "StatefulSet" && n.Candidate.Name != s.Source.Name ||
			n.evictFirst() && !n.SourceRetired || n.Storage != "none" && !n.StorageFenced {
			return errors.New("missing replacement identity or release evidence")
		}
	case "SandboxReady":
		if !txID.MatchString(n.Candidate.ID) || n.Candidate.ID == s.Source.ID {
			return errors.New("missing sandbox claim")
		}
	case "Holding":
		if n.Held.Count < 1 || !token.MatchString(n.Held.Chain) {
			return errors.New("no held write witness")
		}
	case "Freezing":
		w := n.Before
		if !token.MatchString(w.RunID) || w.Hostname == "" || w.Count != n.Held.Count || w.Chain != n.Held.Chain ||
			n.Storage != "none" && (w.FD < 3 || w.Offset <= 0 || !txID.MatchString(w.StorageSHA256)) {
			return errors.New("incomplete application or file witness")
		}
	case "Commit":
		d := n.Destination
		if !n.VerificationGated || d.UID != n.Candidate.UID || d.ID != n.Candidate.ID || d.Name != n.Candidate.Name ||
			d.Node != n.Target || d.Image != n.Source.Image || d.Container != n.Source.Container || d.IP == "" || n.Before != n.After {
			return errors.New("execution continuity or destination identity unproven")
		}
	case "Activated", "RolledBack":
		if !n.RouteVerified || n.Resumed.Count != n.Held.Count+1 || !token.MatchString(n.Resumed.Chain) ||
			n.Resumed.Chain == n.Held.Chain || n.Before != n.After {
			return errors.New("missing first acknowledgement or route proof")
		}
	case "Committed":
		if !n.SourceRetired {
			return errors.New("source retirement unproven")
		}
	}
	return nil
}
