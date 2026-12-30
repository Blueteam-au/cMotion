package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func importedPod() state {
	s := fresh()
	s.DirectCRI = true
	s.Source.Container = "catalog"
	s.Source, s.SourceRuntime = observedCRI(s.Source, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "", "e")
	s.SubjectUID = s.Source.UID
	s.SourceRoutes = standaloneRoutes(s.Source.UID)
	s.SourceSpec = strings.Repeat("b", 64)
	s.Origin = origin{UID: s.Source.UID, ID: s.Source.ID, Hostname: s.Source.Name, ServiceUID: s.Service.UID,
		RunID: strings.Repeat("d", 40), ResidentSHA256: tx, SpecSHA256: s.SourceSpec}
	return s
}

func TestOriginalProcessBeforeRuntimeClass(t *testing.T) {
	s := importedPod()
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*state){
		func(s *state) { s.Origin = origin{} },
		func(s *state) { s.Origin.RunID = "" },
		func(s *state) { s.Origin.ServiceUID = "another" },
		func(s *state) { s.Origin.ID = tx },
		func(s *state) { s.Origin.Hostname = "another" },
		func(s *state) { s.SourceRuntime.CRI.Handler = "cmotion" },
		func(s *state) { s.SourceSpec = tx },
		func(s *state) { s.FinalSpec = s.SourceSpec },
		func(s *state) { s.SourceRoutes = nil },
		func(s *state) { s.Origin.ResidentSHA256 = "" },
	} {
		n := s
		change(&n)
		if n.start() == nil {
			t.Fatal("accepted an unrelated or unconfirmed application")
		}
	}
	w := witness{RunID: s.Origin.RunID, ResidentSHA256: tx, Hostname: s.Origin.Hostname}
	if !s.residentMatches(w) {
		t.Fatal("rejected original application")
	}
	for _, change := range []func(*witness){
		func(w *witness) { w.ResidentSHA256 = s.SourceSpec },
		func(w *witness) { w.Hostname = "changed" },
		func(w *witness) { w.RunID = strings.Repeat("c", 40) },
	} {
		n := w
		change(&n)
		if s.residentMatches(n) {
			t.Fatal("accepted a changed resident process")
		}
	}
}

func TestImportRequiresOwnershipAcrossUIDs(t *testing.T) {
	s := importedPod()
	s.Source, s.SourceRuntime = observedCRI(dst, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "cmotion", "f")
	s.Source.Container, s.SourceRuntime.CRI.Container = "catalog", "catalog"
	s.SourceRoutes = standaloneRoutes(s.Source.UID)
	s.SubjectUID = s.Source.UID
	s.Target = "a"
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(s)
	if new(ledger).record(body) == nil {
		t.Fatal("accepted import from a replacement without ownership")
	}
	s.Phase = "Commit"
	if s.validOrigin() {
		t.Fatal("missing destination specification")
	}
	s.DestinationSpec = s.SourceSpec
	if !s.validOrigin() {
		t.Fatal("expected matching destination specification")
	}
	s.Phase = "Committed"
	if s.validOrigin() {
		t.Fatal("missing final specification")
	}
	s.FinalSpec = s.SourceSpec
	if !s.validOrigin() {
		t.Fatal("expected matching final owner")
	}
}

func TestImportedControllerRequiresBothOriginalOwners(t *testing.T) {
	s := importedPod()
	s.Source.Container = "redis"
	s.Kind = "Deployment"
	s.SubjectUID = "deployment"
	s.Origin.ControllerUID = s.SubjectUID
	s.Origin.ParentUID = "replicaset"
	s.Control = &control{UID: s.Origin.ParentUID}
	s.Sibling = &peerSample{}
	if !s.validOrigin() {
		t.Fatal("qualified Deployment rejected")
	}
	s.Control.UID = "changed"
	if s.validOrigin() {
		t.Fatal("accepted different ReplicaSet")
	}
	s.Kind = "StatefulSet"
	s.Control.UID = s.Origin.ParentUID
	if s.validOrigin() {
		t.Fatal("different owners for StatefulSet ordinal")
	}
	s.Control.UID = s.SubjectUID
	s.Origin.ParentUID = s.SubjectUID
	if !s.validOrigin() {
		t.Fatal("qualified StatefulSet rejected")
	}
	s.SubjectUID = "other-set"
	if s.validOrigin() {
		t.Fatal("accepted different StatefulSet")
	}
}

func TestTrackedCatalog(t *testing.T) {
	s := importedPod()
	s.DirtyPages = true
	s.SourceRuntime.SystemdCgroup = true
	if s.validTracking() {
		t.Fatal("admitted unknown catalog size")
	}
	s.Origin.ResidentBytes = 4 << 20
	if !s.validTracking() {
		t.Fatal("rejected qualified catalog")
	}
	s.DirtyPages = false
	if !s.validOrigin() {
		t.Fatal("rejected matching full dump control")
	}
	s.Origin.ResidentBytes++
	if s.validOrigin() {
		t.Fatal("unqualified catalog size")
	}
	s.Origin.ResidentBytes--
	s.DirtyPages = true
	s.SourceRuntime.SystemdCgroup = false
	if s.validTracking() {
		t.Fatal("unqualified runtime")
	}
}
