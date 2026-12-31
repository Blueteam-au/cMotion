package main

import (
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func catalogStates() (state, state) {
	s, n := reservationPair()
	s.Storage, s.App, s.Phase = "local", "solo", "Copying"
	s.LocalRoot, s.Binding, s.ClaimState = localStart().LocalRoot, localStart().Binding, stableFixture("local")
	s.Profile.LocalPV = "cmotion-a"
	s.Source.Container, s.SourceRuntime.CRI.Container = "catalog", "catalog"
	s.Origin = origin{UID: s.Source.UID, ID: s.Source.ID, Hostname: s.Source.Name, ServiceUID: s.Service.UID,
		RunID: strings.Repeat("c", 40), ResidentSHA256: tx, SpecSHA256: tx, Layout: tx}
	s.SourceSpec, s.SourceRuntime.Layout, s.LayoutAudited = tx, tx, true
	pair := s.localBindings()
	s.Origin.Local = importedLocal{Node: "a", Root: s.LocalRoot, FD: 7, Offset: int64(localproof.CatalogOffset),
		PrefixSHA256: strings.Repeat("6", 64), Active: pair["a"], Standby: pair["b"]}
	s.PodPreview.RestartPolicy = "Never"
	s.PodPreview.Replica = &[2]plan.ReplicaBinding{}
	s.MountScope = &mountScope{Volumes: map[string]volumeIdentity{}}
	for i, worker := range []string{"a", "b"} {
		v := pair[worker]
		name := "cmotion-" + worker
		s.MountScope.Volumes[worker] = volumeIdentity{name, v.PV, v.Claim}
		s.PodPreview.Replica[i] = plan.ReplicaBinding{
			Claim:  plan.Identity{Kind: "PersistentVolumeClaim", Name: name, Namespace: s.PodPreview.Source.Namespace, UID: v.Claim, Version: "12"},
			Volume: plan.Identity{Kind: "PersistentVolume", Name: name, UID: v.PV, Version: "33"}}
	}
	a := *s.PodPreview
	replica := *a.Replica
	a.Replica = &replica
	a.Reservation = n.PodReservation.Reservation
	n = s
	n.PodReservation = &a
	n.Pending = &reservation{UID: a.Reservation.UID, Name: a.Reservation.Name, Node: n.Target}
	n.Phase = "Prepared"
	return s, n
}

func TestLocalCatalogReservation(t *testing.T) {
	s, n := catalogStates()
	if !s.validOrigin() || !s.validReservation() || !s.preservesReservation(n) || !s.checkLocal(n) {
		t.Fatal("matching unscheduled catalog could not be reserved")
	}
	for i, change := range []func(*state){
		func(s *state) { s.Pending = nil }, func(s *state) { s.Pending.UID = s.Source.UID },
		func(s *state) { s.Pending.Node = s.Source.Node }, func(s *state) { s.PodReservation = nil },
		func(s *state) { s.PodReservation.Replica[0].Claim.Version = "other" },
		func(s *state) { s.PodReservation.Replica[1].Volume.UID = "other" },
		func(s *state) { s.PodPreview.Replica = nil }, func(s *state) { s.MountScope = nil },
		func(s *state) { s.MountScope.Volumes["b"] = s.MountScope.Volumes["a"] },
		func(s *state) { s.Source.Container = "redis" }, func(s *state) { s.Profile.LocalPV = "cmotion-b" },
		func(s *state) { s.GuardedRestore = true }, func(s *state) { s.DirtyPages = true },
		func(s *state) { s.LayoutAudited = false }, func(s *state) { s.Origin.Local.Root = tx },
		func(s *state) { s.Origin.Local.FD = 2 }, func(s *state) { s.Origin.Local.Offset++ },
		func(s *state) { s.Origin.Local.Standby = s.Origin.Local.Active },
		func(s *state) { s.Candidate.Name = "foreign" }, func(s *state) { s.Origin.Local = importedLocal{} },
	} {
		s, n = catalogStates()
		change(&n)
		if s.preservesReservation(n) {
			t.Fatalf("accepted local reservation change %d", i)
		}
	}
}

func catalogPasses(t *testing.T, s state) state {
	t.Helper()
	seed := localproof.AOFSeed{PrefixSHA256: s.Origin.Local.PrefixSHA256, ResidentSHA256: s.Origin.ResidentSHA256}
	prior := 0
	for i, name := range []string{"initial", "delta", "final"} {
		diskPass(t, &s, name)
		d := &s.DiskCopies[i].Receipt
		point := progress{Count: int64(4*i + 1), Chain: strings.Repeat("d", 40)}
		d.End = localproof.AOFEnd{Seed: seed, Count: point.Count, Chain: point.Chain}
		d.Tree.Files[1].Size, d.Tree.Files[2].Size = d.End.Size(), 102
		d.Bytes = d.End.Size() - prior
		if i == 0 {
			d.Bytes += 102
		}
		prior = d.End.Size()
		if i < 2 {
			s.Rounds[i].TrafficBefore = point
			s.Rounds[i].TrafficAfter = progress{Count: point.Count + 1, Chain: strings.Repeat("e", 40)}
		} else {
			s.Held = point
			s.Before = witness{RunID: s.Origin.RunID, Hostname: s.Origin.Hostname, Count: point.Count, Chain: point.Chain, FD: 7, Offset: int64(prior),
				ResidentSHA256: seed.ResidentSHA256, PrefixSHA256: seed.PrefixSHA256, StorageSHA256: tx}
		}
		if !s.localReceipt(i) {
			t.Fatalf("valid catalog pass %s rejected", name)
		}
		d.End.Seed.PrefixSHA256 = tx
		if s.localReceipt(i) {
			t.Fatal("switched catalog prefix")
		}
		d.End.Seed = seed
		d.Bytes++
		if s.localReceipt(i) {
			t.Fatal("foreign delta")
		}
		d.Bytes--
	}
	return s
}

func TestCatalogCommitRequiresEveryAcknowledgedExtent(t *testing.T) {
	_, s := catalogStates()
	s = catalogPasses(t, s)
	for _, change := range []func(*state){
		func(s *state) { s.Before.Offset++ }, func(s *state) { s.Before.FD++ },
		func(s *state) { s.Before.PrefixSHA256 = tx }, func(s *state) { s.Held.Count++ },
		func(s *state) { s.Before.StorageSHA256 = "" }, func(s *state) { s.Before.ResidentSHA256 = "" },
	} {
		n := s
		change(&n)
		if n.localReceipt(2) {
			t.Fatal("unproven final catalog")
		}
	}
}
