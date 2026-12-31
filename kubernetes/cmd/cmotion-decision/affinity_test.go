package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func retainedCatalog(t *testing.T) (state, string, string, string) {
	t.Helper()
	_, s := catalogStates()
	s.Source.Node, s.Target = "worker-a", "worker-b"
	s.SourceRuntime.CRI.Namespace = "motion-runtime"
	s.Origin.Local.RetainClaim = true
	s.Origin.Local.Node = s.Source.Node
	s.Origin.Local.Standby = s.Origin.Local.Active
	s.Binding = json.RawMessage(`{"worker-a":{"pv":"disk-a","claim":"claim-a"},"worker-b":{"pv":"disk-a","claim":"claim-a"}}`)
	s.Profile.LocalPV = localproof.Catalog
	s.Pending.Node = s.Target
	s.MountScope.Volumes = map[string]volumeIdentity{}
	for _, n := range []string{s.Source.Node, s.Target} {
		s.MountScope.Volumes[n] = volumeIdentity{localproof.Catalog, "disk-a", "claim-a"}
	}
	const old = `{"apiVersion":"v1","kind":"PersistentVolume","metadata":{"uid":"disk-a","name":"cmotion-catalog","resourceVersion":"33"},"spec":{
"local":{"path":"/var/lib/cmotion-replica/active"},"accessModes":["ReadWriteOnce"],"capacity":{"storage":"1Gi"},
"volumeMode":"Filesystem","persistentVolumeReclaimPolicy":"Retain","claimRef":{"name":"cmotion-catalog","namespace":"motion-runtime","uid":"claim-a"},
"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"kubernetes.io/hostname","operator":"In","values":["worker-a"]}]}]}}},"status":{"phase":"Bound"}}`
	p, err := localproof.ObservePV([]byte(old))
	if err != nil {
		t.Fatal(err)
	}
	patch, err := p.Patch([]byte(old), s.Tx, s.Target)
	var ops []struct{ Value json.RawMessage }
	if err != nil || json.Unmarshal(patch, &ops) != nil || len(ops) != 6 {
		t.Fatal("invalid proposed patch")
	}
	dry := strings.NewReplacer(`"metadata":{`, `"metadata":{"annotations":`+string(ops[5].Value)+",", "worker-a", "worker-b").Replace(old)
	live := strings.Replace(dry, `"33"`, `"34"`, 1)
	preview, err := localproof.ObservePV([]byte(dry))
	if err != nil {
		t.Fatal(err)
	}
	s.PVPreview = &preview
	for _, a := range []*plan.AdmissionAudit{s.PodPreview, s.PodReservation} {
		a.Source.Namespace = "motion-runtime"
		a.LocalAffinity = &p
		a.Replica[0].Claim.Name, a.Replica[0].Volume.Name = localproof.Catalog, localproof.Catalog
		a.Replica[0].Claim.Namespace = a.Source.Namespace
		a.Replica[1] = a.Replica[0]
	}
	s.PodReservation.Reservation.Namespace = "motion-runtime"
	if !s.validReservation() || !s.validOrigin() {
		t.Fatal("invalid same-claim Pod")
	}
	s = catalogPasses(t, s)
	raw, err := json.Marshal(s.DiskCopies[2].Receipt)
	if err != nil {
		t.Fatal(err)
	}
	digest := localproof.Digest(raw)
	s.DiskCopies[2].digest = digest
	s.LocalBefore = &localproof.Pair{Source: localproof.Observation{Identity: s.LocalRoot, Receipt: digest, Location: "active"},
		Target: localproof.Observation{Identity: strings.Repeat("2", 64), Receipt: digest, Location: "final"}}
	retired := s.LocalBefore.At("retired", "final")
	s.LocalRevoked = &retired
	s.SourceRetired = true
	s.PVSourceGone = s.Source.UID
	s.FrozenLayout = s.Origin.Layout
	s.Phase = "LocalRevoked"
	return s, old, dry, live
}

func TestAffinityDecisionAfterInterruptedPatch(t *testing.T) {
	s, old, dry, live := retainedCatalog(t)
	ask := func(s state, raw, action string) {
		t.Helper()
		current, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		l := ledger{Seen: map[string]bool{s.Tx: true}, Current: current, Namespace: s.Namespace}
		var out bytes.Buffer
		err = l.affinity(s.Tx, strings.NewReader(raw), &out)
		if action == "" {
			if err == nil || out.Len() != 0 {
				t.Fatal("unexpected decision", s.Phase)
			}
			return
		}
		var answer affinityDecision
		if err != nil || json.Unmarshal(out.Bytes(), &answer) != nil || answer.Action != action ||
			(len(answer.Patch) > 0) != (action == "dry-run" || action == "patch") {
			t.Fatal("wrong action", s.Phase, action, err)
		}
	}
	if !slices.Equal(s.next(), []string{"RelocatingPV"}) || !s.inspectLocal() {
		t.Fatal("missing explicit operation")
	}
	ask(s, old, "")
	early := s
	early.FrozenLayout = ""
	early.Phase = "Copying"
	early.Pending, early.PodReservation, early.PVPreview = nil, nil, nil
	early.Held, early.Before = progress{}, witness{}
	early.SourceRetired = false
	early.PVSourceGone = ""
	early.LocalBefore, early.LocalRevoked = nil, nil
	early.Rounds, early.DiskCopies = early.Rounds[:2], early.DiskCopies[:2]
	ask(early, old, "dry-run")
	ask(early, dry, "previewed")
	ask(early, live, "")
	s.Phase = "RelocatingPV"
	if action, err := s.recovery(); err != nil || action != "inspect-local" {
		t.Fatal("unsafe recovery", action, err)
	}
	ask(s, old, "patch")
	ask(s, dry, "")
	ask(s, live, "confirmed")
	ask(s, strings.Replace(live, "claim-a", "claim-c", 1), "")
	ask(s, strings.Replace(old, `"33"`, `"34"`, 1), "")
	ask(s, strings.Replace(live, "worker-b", "worker-a", 1), "")
	next := s
	next.Phase = "ActivatingLocal"
	moved, err := localproof.ObservePV([]byte(live))
	if err != nil {
		t.Fatal(err)
	}
	next.PVMoved = &moved
	for _, observation := range []*localproof.Placement{nil, s.initialPlacement(), &moved} {
		next.PVInspected = observation
		if !s.checkLocal(next) || !next.validAffinity() {
			t.Fatal("valid recovery observation rejected")
		}
	}
	ask(next, live, "confirmed")
	ask(next, old, "")
	next.PVInspected = s.PVPreview
	if s.checkLocal(next) || next.validAffinity() {
		t.Fatal("dry run allowed release")
	}
	next.PVInspected = nil
	next.PVMoved = nil
	if s.checkLocal(next) || next.validAffinity() {
		t.Fatal("no placement proof")
	}
	next.PVMoved = &moved
	next.Phase = "Committed"
	previous := owner{LocalPlacement: next.committedPlacement()}
	if s.continuesPlacement(previous, true) || previous.LocalPlacement != &moved {
		t.Fatal("old placement accepted")
	}
	early.PodPreview.LocalAffinity = &moved
	if !early.continuesPlacement(previous, true) || early.continuesPlacement(owner{}, false) {
		t.Fatal("untracked previous placement")
	}
}

func TestPairCannotChangeAffinity(t *testing.T) {
	_, n := catalogStates()
	n.Phase = "LocalRevoked"
	if !slices.Equal(n.next(), []string{"ActivatingLocal"}) {
		t.Fatal("unexpected update permission")
	}
	n.Phase = "RelocatingPV"
	if n.validAffinity() || n.validReservation() {
		t.Fatal("regular pair allowed affinity change")
	}
	s, _, _, _ := retainedCatalog(t)
	for i, edit := range []func(*state){
		func(s *state) { s.SourceRetired = false },
		func(s *state) { s.LocalRevoked = nil },
		func(s *state) { s.PVPreview = nil },
		func(s *state) { s.PVInspected = s.initialPlacement() },
		func(s *state) { s.Origin.Local.RetainClaim = false },
		func(s *state) { s.Origin.Local.Standby.Claim = "other" },
		func(s *state) { s.Binding = json.RawMessage(`{}`) },
		func(s *state) { s.StorageFenced = true },
	} {
		n := s
		n.Phase = "RelocatingPV"
		edit(&n)
		if _, err := n.recovery(); err == nil {
			t.Fatal("unsafe recovery", i)
		}
	}
}
