package main

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func priorController(disk bool) state {
	s := importedPod()
	s.Source.Container = "redis"
	s.Origin.Layout = tx
	s.LayoutAudited = true
	s.SourceRuntime.Layout = tx
	s.SourceRuntime.CRI.Container = "redis"
	s.SubjectUID = "workload"
	s.Origin.ControllerUID = s.SubjectUID
	s.OriginalConfig = &configuration{UID: "config", Version: "10", Immutable: true, Digest: tx, Files: 2}
	s.Profile.ConfigDigest = tx
	s.Control = &control{UID: "rs", Revision: "v1", BudgetUID: "pdb"}
	o := importedController{Revision: "v1", BudgetUID: "pdb", Config: *s.OriginalConfig}
	if !disk {
		s.Kind, s.App = "Deployment", "web"
		s.Source.Name = "web-one"
	} else {
		s.Kind, s.App, s.Storage = "StatefulSet", "store", "nfs"
		s.Source.Name = "store-0"
		s.Control.UID, s.Control.Slot = s.SubjectUID, "0"
		s.ClaimState = stableFixture(s.Storage)
		s.Profile.CSI = true
		s.ShareSource = exportObservation(s.Source.UID, "a", "a", "1")
		o.Backend, o.Epoch, o.Binding = s.ShareSource.Backend, s.ShareSource.Epoch, s.ShareSource.Binding
		o.HeadlessUID = "headless"
		o.Stats = statsIdentity{tx, strings.Repeat("c", 64)}
		pin := o.Stats
		s.MountScope = &mountScope{Stats: &pin}
	}
	s.Origin.Hostname = s.Source.Name
	s.Origin.Single = o
	s.Origin.ParentUID = s.Control.UID
	s.SourceRoutes = &plan.RoutePlan{Services: []plan.ServiceRoute{observedService(s.App, s.Service.UID, s.Source.UID)}}
	if disk {
		s.SourceRoutes.Services = append(s.SourceRoutes.Services, observedService("store-headless", o.HeadlessUID, s.Source.UID))
	}
	return s
}

func TestOriginalControllerVolume(t *testing.T) {
	for _, disk := range []bool{false, true} {
		s := priorController(disk)
		if !s.validOrigin() || !s.validLayout() {
			t.Fatal("refused qualified origin", disk)
		}
		for i, change := range []func(*state){
			func(s *state) { s.Origin.Single = importedController{} },
			func(s *state) { s.Origin.Single.Config.UID = "other" },
			func(s *state) { s.Origin.Single.Revision = "other" },
			func(s *state) { s.Control.BudgetUID = "other" },
			func(s *state) { s.Origin.Single.HeadlessUID = "other" },
			func(s *state) { s.Profile.CSI = !s.Profile.CSI },
			func(s *state) { s.Sibling = &peerSample{} },
			func(s *state) { s.Origin.Layout = "" },
			func(s *state) { s.SourceRoutes = nil },
			func(s *state) { s.Origin.Single.Binding.ClaimUID = "other" },
		} {
			s := priorController(disk)
			change(&s)
			if s.validOrigin() {
				t.Fatal("accepted unrelated controller inputs", disk, i)
			}
		}
	}
	for i, change := range []func(*state){
		func(s *state) { s.ShareSource.Epoch = strings.Repeat("b", 64) },
		func(s *state) { s.ShareSource.Access = []string{"b"} },
		func(s *state) { s.ShareSource.Mounts = nil },
		func(s *state) { s.ShareSource.Binding.VolumeUID = "other" },
		func(s *state) { s.Origin.Single.Stats.Volume = tx },
		func(s *state) { s.ClaimState = nil },
		func(s *state) { s.Control.Slot = "1" },
		func(s *state) { s.MountScope = nil },
		func(s *state) { s.Origin.Single.Backend = tx },
	} {
		s := priorController(true)
		change(&s)
		if s.validOrigin() {
			t.Fatal("accepted changed storage", i)
		}
	}
	for _, phase := range []string{"ReleasingStorage", "StorageStopped", "StartingStorage", "ReleasedStorage"} {
		s := priorController(true)
		s.Phase, s.FrozenLayout = phase, tx
		if !s.validLayout() {
			t.Fatal(phase)
		}
		s.FrozenLayout = ""
		if s.validLayout() {
			t.Fatal("lost frozen layout", phase)
		}
	}
}

func stagedController() state {
	s := priorController(true)
	s.Source.Node, s.Target = "worker-a", "worker-b"
	s.Storage = "csi"
	s.ClaimState = stableFixture(s.Storage)
	s.ShareSource = nil
	k := fmt.Sprintf("%x", sha256.Sum256([]byte("vdisk.cmotion.test/cmotion-guest-disk/fs")))
	p := diskObservation(s.Source.Node, s.Source.UID, uuid(12), 1)
	p.Binding = csifence.Binding{Driver: nativejob.DiskDriver, DriverUID: uuid(11), ClaimUID: uuid(7), VolumeUID: uuid(8),
		VolumeKey: k, StageKey: guestDiskStage, AccessMode: "ReadWriteOncePod", FilesystemID: "fs"}
	p.Stage = &csifence.Stage{Key: guestDiskStage, Node: s.Source.Node}
	p.Provider.VolumeKey = k
	p.Registrations = map[string]string{s.Source.Node: uuid(13) + "/worker-a", s.Target: uuid(14) + "/worker-b"}
	s.CSISource = p
	v := volumeIdentity{nativejob.DiskVolume, p.Binding.VolumeUID, p.Binding.ClaimUID}
	s.MountScope = &mountScope{StageKey: guestDiskStage, Volumes: map[string]volumeIdentity{s.Source.Node: v, s.Target: v}}
	o := &s.Origin.Single
	o.Backend, o.Epoch, o.Stats = "", "", statsIdentity{}
	o.Binding = p.Binding
	o.Disk = importedDisk{AttachmentUID: uuid(12), Version: csistatus.Version("0.1.0"), WorkerA: p.Registrations[s.Source.Node], WorkerB: p.Registrations[s.Target]}
	return s
}

func TestOrdinaryStagedController(t *testing.T) {
	s := stagedController()
	if !s.validOrigin() || !s.validLayout() {
		t.Fatal("original staged controller rejected")
	}
	for _, change := range []func(*state){
		func(s *state) { s.Origin.Single.Disk.AttachmentUID = uuid(90) },
		func(s *state) { s.Origin.Single.Disk.Version = tx },
		func(s *state) { s.Origin.Single.Disk.WorkerB = uuid(91) },
		func(s *state) { s.CSISource.Provider.Generation = 3 },
		func(s *state) { s.CSISource.Stage = nil },
		func(s *state) { s.Origin.Single.Epoch = tx },
		func(s *state) { s.MountScope.Volumes[s.Target] = volumeIdentity{} },
		func(s *state) { s.Origin.Single.Binding.ClaimUID = uuid(92) },
	} {
		n := stagedController()
		change(&n)
		if n.validOrigin() {
			t.Fatal("changed original disk accepted")
		}
	}
	for _, phase := range []string{"AwaitingDetach", "Detached", "AllowingAttach", "ReleasedStorage"} {
		s.Phase = phase
		s.FrozenLayout = s.Origin.Layout
		if !s.validLayout() {
			t.Fatal("lost frozen layout at", phase)
		}
		s.FrozenLayout = ""
		if s.validLayout() {
			t.Fatal("missing source layout accepted at", phase)
		}
	}
	s.Source.UID = uuid(81)
	s.Source.Node, s.Target = s.Target, s.Source.Node
	p := diskObservation(s.Source.Node, s.Source.UID, uuid(82), 3)
	p.Registrations = s.CSISource.Registrations
	p.Stage = &csifence.Stage{Key: guestDiskStage, Node: s.Source.Node}
	p.Binding = s.CSISource.Binding
	p.Provider.VolumeKey = p.Binding.VolumeKey
	s.CSISource = p
	if !s.validImportedDisk(s.Origin.Single) {
		t.Fatal("return migration refused")
	}
	p.Attachments[0].UID = s.Origin.Single.Disk.AttachmentUID
	if s.validImportedDisk(s.Origin.Single) {
		t.Fatal("first attachment reused")
	}
}
