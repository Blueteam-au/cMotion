package main

import (
	"encoding/json"
	"io"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

func (s state) initialPlacement() *localproof.Placement {
	if s.PodPreview == nil {
		return nil
	}
	return s.PodPreview.LocalAffinity
}

func (s state) continuesPlacement(previous owner, exists bool) bool {
	current := s.initialPlacement()
	if !exists {
		return current == nil || current.Marker == ""
	}
	if current == nil {
		return previous.LocalPlacement == nil
	}
	return previous.LocalPlacement != nil && *current == *previous.LocalPlacement
}

func (s state) committedPlacement() *localproof.Placement {
	if s.Phase == "Committed" {
		return s.PVMoved
	}
	return s.initialPlacement()
}

// The pair protocol must never gain permission to edit a PV. Even for
// the sole retained claim, the preview is distinct from a live move.
func (s state) validAffinity() bool {
	p := s.initialPlacement()
	if s.Origin.Local.RetainClaim && s.SourceRetired {
		if s.Source.UID == "" || s.PVSourceGone != s.Source.UID {
			return false
		}
	} else if s.PVSourceGone != "" {
		return false
	}
	empty := s.PVMoved == nil && s.PVInspected == nil
	if !s.Origin.Local.RetainClaim {
		return p == nil && s.PVPreview == nil && empty && s.Phase != "RelocatingPV"
	}
	if p == nil || !p.Valid() || p.Node != s.Source.Node || s.Storage != "local" {
		return false
	}
	switch s.Phase {
	case "Preparing", "Copying":
		return empty && s.PVPreview == nil
	}
	if s.PVPreview == nil || !p.Matches(*s.PVPreview, s.Tx, s.Target, true) {
		return false
	}
	switch s.Phase {
	case "ActivatingLocal", "ReleasedStorage", "Reserved", "SandboxReady", "Restoring", "Commit", "Publishing", "Activated", "Committed":
		if !s.SourceRetired || s.LocalRevoked == nil || s.PVMoved == nil || !p.Matches(*s.PVMoved, s.Tx, s.Target, false) {
			return false
		}
		return s.PVInspected == nil || *s.PVInspected == *p || *s.PVInspected == *s.PVMoved
	default:
		return empty
	}
}

type affinityDecision struct {
	Action   string               `json:"action"`
	Observed localproof.Placement `json:"observed"`
	Patch    json.RawMessage      `json:"patch,omitempty"`
}

// The driver supplies the unmodified PV over a private pipe. It can ask
// for a dry run before freezing. Only a durable RelocatingPV record may
// authorize a live conditional change. Observing the exact postcondition
// after an interrupted call never produces another patch.
func (l *ledger) affinity(tx string, in io.Reader, out io.Writer) error {
	var s state
	if !pipe(in) || !pipe(out) || !txID.MatchString(tx) || !l.Seen[tx] ||
		json.Unmarshal(l.Current, &s) != nil || s.Tx != tx || s.Namespace != l.Namespace ||
		!s.Origin.Local.RetainClaim || !s.validLayout() || !s.validOrigin() || !s.validReservation() {
		return localproof.ErrAffinity
	}
	previous, exists := l.Owners[s.App]
	if !s.continuesPlacement(previous, exists) {
		return localproof.ErrAffinity
	}
	switch s.Phase {
	case "Copying":
		if len(s.Rounds) != 2 || len(s.DiskCopies) != 2 || !s.localReceipt(0) || !s.localReceipt(1) ||
			s.SourceRetired || s.StorageFenced || s.Held != (progress{}) || s.Destination != (task{}) {
			return localproof.ErrAffinity
		}
	case "RelocatingPV", "ActivatingLocal":
		if !s.inspectLocal() {
			return localproof.ErrAffinity
		}
	default:
		return localproof.ErrAffinity
	}
	raw, err := io.ReadAll(io.LimitReader(in, (1<<20)+1))
	if err != nil {
		return localproof.ErrAffinity
	}
	got, err := localproof.ObservePV(raw)
	if err != nil {
		return err
	}
	r := affinityDecision{Observed: got}
	p := s.initialPlacement()
	switch {
	case s.Phase == "ActivatingLocal":
		if got != *s.PVMoved {
			return localproof.ErrAffinity
		}
		r.Action = "confirmed"
	case got == *p:
		r.Action = "dry-run"
		if s.Phase == "RelocatingPV" {
			r.Action = "patch"
		}
		r.Patch, err = p.Patch(raw, tx, s.Target)
		if err != nil {
			return err
		}
	case s.Phase == "Copying" && p.Matches(got, tx, s.Target, true):
		r.Action = "previewed"
	case s.Phase == "RelocatingPV" && p.Matches(got, tx, s.Target, false):
		r.Action = "confirmed"
	default:
		return localproof.ErrAffinity
	}
	return json.NewEncoder(out).Encode(r)
}
