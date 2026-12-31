package main

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func diskPublicationAt(phase string) state {
	s := priorController(true)
	p := relayAt(phase)
	d := dst
	d.Name = s.Source.Name
	s.Destination, s.DestinationRuntime = observedCRI(d, p.Destination.UID, "cmotion", "f")
	uid := s.Destination.UID
	s.Candidate.UID, s.Candidate.ID, s.Candidate.Name = uid, d.ID, d.Name
	s.Phase, s.SupervisedRelay, s.StorageFenced, s.SourceRetired, s.VerificationGated = phase, true, true, true, true
	s.StorageCandidate = uid
	s.ShareStopped = exportObservation(uid, "", "", "1")
	s.ShareGranted = exportObservation(uid, "", "b", "2")
	s.ShareTarget = exportObservation(uid, "b", "b", "2")
	s.Held, s.Resumed, s.RouteVerified = p.Held, p.Resumed, p.RouteVerified
	s.DestinationSpec = s.Origin.SpecSHA256
	s.DestinationRuntime.Layout, s.FrozenLayout = tx, tx
	s.StoppedLayout = &stoppedLayout{s.Source.UID, uid, d.ID, tx}
	s.LayoutComparison = &executionComparison{ProcessLayout: "match", ApplicationContinuity: "unverified"}
	s.FreezingConfig, s.ReservedConfig, s.RestoreConfig = s.OriginalConfig, s.OriginalConfig, s.OriginalConfig
	s.VerifiedConfig, s.PublishingConfig = s.OriginalConfig, s.OriginalConfig
	s.Before = witness{RunID: s.Origin.RunID, Count: s.Held.Count, Chain: s.Held.Chain, ResidentSHA256: tx,
		Hostname: s.Source.Name, FD: 7, Offset: 1052286, StorageSHA256: tx}
	s.After = s.Before
	if phase != "Publishing" {
		s.ResumeRoutes = &plan.RoutePlan{Services: []plan.ServiceRoute{observedService("store", s.Service.UID, uid),
			observedService("store-headless", s.Origin.Single.HeadlessUID, uid)}}
	}
	if phase == "Activated" {
		w := s.After
		w.Count, w.Chain = s.Resumed.Count, s.Resumed.Chain
		suffix := "*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nincr\r\n$5\r\ncount\r\n*3\r\n$3\r\nset\r\n$5\r\nchain\r\n$40\r\n" +
			w.Chain + "\r\n*1\r\n$4\r\nEXEC\r\n"
		w.Offset += int64(len(suffix))
		w.StorageSHA256 = strings.Repeat("9", 64)
		s.FirstWrite = &firstWrite{Witness: w, Share: exportObservation(uid, "b", "b", "2"),
			PrefixSHA256: tx, SuffixSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(suffix)))}
	}
	return s
}

func TestStatefulSetPublication(t *testing.T) {
	a, b, c := diskPublicationAt("Publishing"), diskPublicationAt("Resuming"), diskPublicationAt("Activated")
	for _, s := range []*state{&a, &b, &c} {
		if action, err := s.recovery(); err != nil || action != "inspect-publication" {
			t.Fatal(s.Phase, action, err)
		}
		worker, uid, ok := s.expectedMount()
		if !ok || worker != s.Target || uid != s.Destination.UID {
			t.Fatal("no check of exclusive destination publication", s.Phase)
		}
	}
	if !a.checkRelay(b) || !b.checkRelay(c) {
		t.Fatal("qualified release blocked")
	}
	for i, change := range []func(*state){
		func(s *state) { s.FirstWrite = nil },
		func(s *state) { s.FirstWrite.Witness.Offset++ },
		func(s *state) { s.FirstWrite.Witness.FD++ },
		func(s *state) { s.FirstWrite.Witness.RunID = "fresh" },
		func(s *state) { s.FirstWrite.Witness.Count++ },
		func(s *state) { s.FirstWrite.Witness.Chain = s.Before.Chain },
		func(s *state) { s.FirstWrite.Witness.StorageSHA256 = s.Before.StorageSHA256 },
		func(s *state) { s.FirstWrite.Witness.ResidentSHA256 = "" },
		func(s *state) { s.FirstWrite.Share.Access = []string{"a", "b"} },
		func(s *state) { s.FirstWrite.PrefixSHA256 = tx + "a" },
		func(s *state) { s.FirstWrite.SuffixSHA256 = tx },
		func(s *state) { s.StorageFenced = false },
		func(s *state) { s.StorageCandidate = s.Source.UID },
		func(s *state) { s.ShareGranted = nil },
		func(s *state) { s.ShareTarget.Epoch = s.ShareSource.Epoch },
		func(s *state) { s.ShareStopped.Mounts = s.ShareSource.Mounts },
		func(s *state) { s.SiblingAfter = &peerSample{} },
	} {
		bad := diskPublicationAt("Activated")
		change(&bad)
		_, err := bad.recovery()
		if err == nil || b.checkRelay(bad) {
			t.Fatal("accepted inconsistent release", i)
		}
	}
	b.FirstWrite = c.FirstWrite
	if a.checkRelay(b) || b.inspectPublication() {
		t.Fatal("pre-recorded first write")
	}
	x := relayAt("Activated")
	x.FirstWrite = c.FirstWrite
	if x.inspectPublication() {
		t.Fatal("unexpected disk release")
	}
}
