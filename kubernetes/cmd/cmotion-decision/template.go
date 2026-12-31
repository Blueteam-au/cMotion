package main

import (
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

// The independent reservation comparison binds the actual admitted Pod.
// Store only its relationship to the input version. The stale version
// control in the test harness is not part of the authorization protocol.
type templateReceipt struct {
	SourceVersion, Name string
	SelectorTerms       int
}

func (s state) validTemplate() bool {
	v := s.LiveTemplate
	if s.Origin.Template == (templateBinding{}) || s.Phase == "Preparing" || s.Phase == "Copying" {
		return v == nil
	}
	return v != nil && s.PodPreview != nil && s.PodReservation != nil && s.PodReservation.Reservation != nil &&
		v.SourceVersion == s.PodPreview.Source.Version && v.Name == s.Candidate.Name &&
		v.Name == s.PodReservation.Reservation.Name && v.SelectorTerms > 0
}

var errTemplate = errors.New("an unchanged running source, matching preview and current copying transaction are required")

// Avoid printing private Pod manifests to the user's terminal or files.
// The disposable driver supplies the live read and consumes the result
// directly. It alone holds the lab credentials and controls admission.
func pipe(stream any) bool {
	f, ok := stream.(*os.File)
	if !ok {
		return true // in-memory tests
	}
	st, err := f.Stat()
	return err == nil && st.Mode()&os.ModeNamedPipe != 0
}

func (l *ledger) preparePod(tx string, in io.Reader, out io.Writer) error {
	var s state
	if !pipe(in) || !pipe(out) || !txID.MatchString(tx) || !l.Seen[tx] || l.Owners == nil ||
		json.Unmarshal(l.Current, &s) != nil || s.Tx != tx || s.Namespace != l.Namespace ||
		s.Phase != "Copying" || s.PodPreview == nil ||
		!s.validTracking() || len(s.Rounds) != 2 ||
		s.Candidate.Name != "" || s.Candidate.ID != "" || s.SourceRetired || s.StorageFenced ||
		s.Held != (progress{}) || s.VerificationGated || s.Destination != (task{}) {
		return errTemplate
	}
	volumeCount := 0
	if s.Origin.Local != (importedLocal{}) {
		if !s.validImportedLocal() || len(s.DiskCopies) != 2 || !s.localReceipt(0) || !s.localReceipt(1) {
			return errTemplate
		}
		volumeCount = 1
	} else if s.Origin.Template == (templateBinding{}) || !s.GuardedRestore || len(s.DiskCopies) != 0 {
		return errTemplate
	}
	// Recheck the original transaction invariants on a fresh ledger read.
	original := s
	original.Phase, original.Rounds, original.DiskCopies = "Preparing", nil, nil
	if original.start() != nil {
		return errTemplate
	}
	for i, r := range s.Rounds {
		if r.Layer != []string{"initial", "delta"}[i] || !txID.MatchString(r.Digest) || r.Bytes <= 0 {
			return errTemplate
		}
	}
	var audits struct {
		CRIPreview map[string]string
		OCIPreview map[string]plan.OCIPlan
	}
	if json.Unmarshal(l.Current, &audits) != nil || len(audits.CRIPreview) != 1 || len(audits.OCIPreview) != 1 {
		return errTemplate
	}
	p := s.Source
	o := audits.OCIPreview[p.Container]
	if audits.CRIPreview[p.Container] != "match" || !o.ExecutionLayout || !o.SandboxLayout ||
		o.ImageSource != "digest" || !o.ImageMatch || !o.AccountMatch || !o.QoSMatch || o.QoS != p.QoS ||
		!o.VolumeMatch || !o.NonRoot || !o.ReadOnlyRoot || !o.NoNewPrivileges || !o.NoCapabilities ||
		o.Terminal || o.Hooks || o.Devices || o.IDMappings || o.VolumeMounts != volumeCount || o.OtherMounts != 0 {
		return errTemplate
	}
	raw, err := io.ReadAll(io.LimitReader(in, (2<<20)+1))
	if err != nil || !s.PodPreview.RunningSource(raw, s.SourceRuntime.CRI.Identity, p.QoS, s.Origin.Hostname) {
		return errTemplate
	}
	ref := s.PodPreview.Source
	source := replacement.Source{Name: p.Name, Namespace: ref.Namespace,
		UID: p.UID, Version: ref.Version, Node: p.Node, Container: p.Container, Image: p.Image,
		RestartPolicy: s.restartPolicy()}
	var candidate replacement.Candidate
	if s.Origin.Local.RetainClaim {
		candidate, err = replacement.KeepLocal(raw, source, s.Target, "copy-"+tx[:12], s.Profile.LocalPV)
	} else if pair := s.PodPreview.Replica; pair != nil {
		candidate, err = replacement.BuildLocal(raw, source, s.Target, "copy-"+tx[:12], pair[0].Claim.Name, pair[1].Claim.Name)
	} else {
		candidate, err = replacement.Build(raw, source, s.Target, "copy-"+tx[:12])
	}
	if err != nil {
		return err
	}
	data, err := candidate.Request()
	if err != nil {
		return errTemplate
	}
	n, err := out.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}
