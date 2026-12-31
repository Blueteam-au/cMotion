package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func uuid(i int) string { return fmt.Sprintf("00301dde-c498-42ce-80a8-%012d", i) }
func intent() nativejob.Object {
	p := nativejob.Ref{Name: "cache", UID: uuid(1)}
	return nativejob.Object{
		APIVersion: nativejob.Version, Kind: nativejob.Kind, Metadata: kube.Metadata{Namespace: nativejob.Namespace, UID: uuid(2),
			Name: "native-" + strings.Repeat("d", 32), Version: "951", Generation: 1},
		Spec: nativejob.Spec{Action: "Move", NamespaceUID: uuid(3), RuntimeClassUID: uuid(4),
			Subject: nativejob.Subject{Kind: "Pod", Ref: p}, Members: []nativejob.Member{{Ref: p}},
			Source: nativejob.Ref{Name: "worker-a", UID: uuid(5)}, Destination: nativejob.Ref{Name: "worker-b", UID: uuid(6)}}}
}
func requestState() state {
	s := fresh()
	s.Source.Name = "cache"
	s.Source.UID = uuid(1)
	s.SubjectUID = s.Source.UID
	s.Namespace = uuid(3)
	s.Source.Node = "worker-a"
	s.Target = "worker-b"
	s.NativeRequest = &nativejob.Scope{UID: uuid(2), RuntimeClassUID: uuid(4), SourceUID: uuid(5), DestinationUID: uuid(6)}
	s.DirectCRI = true
	s.SourceRoutes = &plan.RoutePlan{}
	return s
}
func activeRequest(t *testing.T, j nativejob.Object) *ledger {
	t.Helper()
	l := &ledger{}
	p, err := l.requestTransition(j, false)
	if err != nil || p.Confirmed || p.Status.Phase != "Running" {
		t.Fatal(err)
	}
	if l.recordRequest(requestState()) == nil {
		t.Fatal("moved before running acknowledgment")
	}
	j.Status = &p.Status
	j.Metadata.Version = "956"
	p, err = l.requestTransition(j, false)
	if err != nil || !p.Confirmed || !l.Request.running() {
		t.Fatal(err)
	}
	return l
}

func TestFirstRequestDurableBeforeFirstTransaction(t *testing.T) {
	dir := t.TempDir() + "/journal"
	j := intent()
	for i := 0; i < 3; i++ {
		b, _ := json.Marshal(j)
		var out bytes.Buffer
		err := run([]string{"start-request", dir, j.Metadata.Name}, bytes.NewReader(b), &out)
		var p nativejob.Progress
		if err != nil || json.Unmarshal(out.Bytes(), &p) != nil || p.Confirmed != (i > 0) || p.Status.Phase != "Running" {
			t.Fatal(i, err, out.String())
		}
		j.Status = &p.Status
		j.Metadata.Version = "956"
	}
}

func TestRefuseRequestScopeChange(t *testing.T) {
	l := activeRequest(t, intent())
	for i, mutate := range []func(*state){
		func(n *state) { n.NativeRequest = nil },
		func(n *state) { n.NativeRequest.UID = uuid(10) },
		func(n *state) { n.NativeRequest.RuntimeClassUID = uuid(10) },
		func(n *state) { n.Namespace = uuid(11) },
		func(n *state) { n.NativeRequest.DestinationUID = uuid(10) },
		func(n *state) { n.Source.UID = uuid(10) },
		func(n *state) { n.Source.Name = "cache-0" },
		func(n *state) { n.Target = "worker-c" },
		func(n *state) { n.Storage = "nfs" },
		func(n *state) { n.SourceRoutes = nil },
		func(n *state) { n.Kind = "Deployment" },
		func(n *state) { n.Phase = "Copying" },
	} {
		s := requestState()
		mutate(&s)
		if l.recordRequest(s) == nil || l.Request.Tx != "" {
			t.Fatal(i)
		}
	}
	s := requestState()
	if l.recordRequest(s) != nil || l.recordRequest(s) == nil {
		t.Fatal("accepted duplicate prepare")
	}
	if _, err := l.requestTransition(l.Request.Object, true); err == nil {
		t.Fatal("unfinished job")
	}
	if _, err := l.requestTransition(l.Request.Object, false); err == nil {
		t.Fatal("replayed accepted task")
	}
}

func TestRequestMustNameBothStorageIdentities(t *testing.T) {
	j := intent()
	j.Spec.Subject = nativejob.Subject{Kind: "StatefulSet", Ref: nativejob.Ref{Name: "db", UID: uuid(7)}}
	j.Spec.IncludeVolumes = true
	m := &j.Spec.Members[0]
	m.ClaimUID, m.VolumeUID = uuid(8), uuid(9)
	l := activeRequest(t, j)
	s := requestState()
	s.SubjectUID, s.Kind, s.Storage = uuid(7), "StatefulSet", "nfs"
	v := volumeIdentity{"pv", m.VolumeUID, m.ClaimUID}
	receipts := []mountstate.Receipt{{Node: "worker-a", UID: uuid(5)}, {Node: "worker-b", UID: uuid(6)}}
	s.MountChecks = map[string][]mountstate.Receipt{"Preparing": receipts}
	s.MountScope = &mountScope{Workers: map[string]string{"worker-a": receipts[0].WorkerKey(), "worker-b": receipts[1].WorkerKey()}, Volumes: map[string]volumeIdentity{"worker-a": v, "worker-b": v}, Stats: &statsIdentity{}}
	s.ShareSource = &csifence.Share{Binding: csifence.Binding{Driver: "nfs.csi.k8s.io", ClaimUID: m.ClaimUID, VolumeUID: uuid(11)}}
	if l.recordRequest(s) == nil {
		t.Fatal("foreign PV")
	}
	s.ShareSource.Binding.VolumeUID = m.VolumeUID
	receipts[1].UID = uuid(66)
	s.MountScope.Workers["worker-b"] = receipts[1].WorkerKey()
	if l.recordRequest(s) == nil {
		t.Fatal("wrong worker UID with valid mount observation")
	}
	receipts[1].UID = uuid(6)
	if l.recordRequest(s) == nil {
		t.Fatal("wrong worker key")
	}
	s.MountScope.Workers["worker-b"] = receipts[1].WorkerKey()
	if err := l.recordRequest(s); err != nil {
		t.Fatal(err)
	}
}

func TestCommittedRequestReconciliation(t *testing.T) {
	l := activeRequest(t, intent())
	s := requestState()
	if err := l.recordRequest(s); err != nil {
		t.Fatal(err)
	}
	s.Destination = dst
	s.Destination.Node, s.Destination.UID = "worker-b", uuid(7)
	s.Phase = "Committed"
	s.Before.RunID = strings.Repeat("f", 40)
	s.After = s.Before
	s.RouteVerified, s.VerificationGated = true, true
	s.FinalRoutes = s.SourceRoutes
	s.Resumed.Count = 1
	s.HoldMs, s.DurationMs = 103.1, 320.4
	if l.recordRequest(s) == nil {
		t.Fatal("missing retirement")
	}
	s.SourceRetired = true
	if err := l.recordRequest(s); err != nil {
		t.Fatal(err)
	}
	l.Current, _ = json.Marshal(s)
	l.Seen = map[string]bool{s.Tx: true}
	j := l.Request.Object
	if _, err := l.requestTransition(j, true); err == nil {
		t.Fatal("no evidence of new owner")
	}
	o := owner{Task: s.Destination, RunID: s.Before.RunID, Writes: s.Resumed.Count}
	o.CRI.ID, o.CRI.UID = o.Task.ID, o.Task.UID
	l.Owners = map[string]owner{s.App: o}
	p, err := l.requestTransition(j, true)
	if err != nil || p.Confirmed || !p.Status.Verified || len(p.Owners) != 1 || p.Status.Moves[0].HoldMillis != 104 ||
		p.Status.Moves[0].DurationMillis != 321 {
		t.Fatal(err)
	}
	j.Status = &p.Status
	j.Metadata.Version = "962"
	j.Status.Moves[0].HoldMillis--
	if _, err := l.requestTransition(j, true); err == nil {
		t.Fatal("accepted wrong API status")
	}
	j.Status.Moves[0].HoldMillis++
	for i := 0; i < 2; i++ {
		a, err := l.requestTransition(j, true)
		if err != nil || !a.Confirmed || l.Request != nil || len(l.Requests) != 1 {
			t.Fatalf("reconcile %d %v", i, err)
		}
	}
	if _, err := l.requestTransition(j, false); err == nil {
		t.Fatal("consumed request reused")
	}
	if l.recordRequest(fresh()) == nil {
		t.Fatal("opt-in ledger accepted unsolicited work")
	}
}

func TestRequestRequiresWholeQueueAndSourceRuntime(t *testing.T) {
	j := intent()
	j.Spec.Subject = nativejob.Subject{Kind: "Node", Ref: j.Spec.Source}
	j.Spec.Action = "Evacuate"
	j.Status = &nativejob.Status{Generation: 1, Phase: "Running"}
	l := ledger{Namespace: uuid(3), Request: &request{Object: j}, Owners: map[string]owner{"cache": {Task: requestState().Source, Storage: "none"}}}
	e := evacuation{ID: tx, From: "worker-a", To: "worker-b", FromUID: uuid(5), ToUID: uuid(6), Queue: []member{{App: "cache", SourceUID: uuid(1)}}}
	if l.requestBatch(e) == nil {
		t.Fatal("missing runtime inventory")
	}
	e.RuntimeAtMS = 1
	if err := l.requestBatch(e); err != nil {
		t.Fatal(err)
	}
	e.ID = strings.Repeat("b", 64)
	if l.requestBatch(e) == nil {
		t.Fatal("different batch")
	}
	e.ID = tx
	e.Queue[0].SourceUID = uuid(11)
	if l.requestBatch(e) == nil {
		t.Fatal("changed queue")
	}
}

func TestRequestDistinguishesAffinityFromReplicatedClaimPair(t *testing.T) {
	s := intent().Spec
	m := s.Members[0]
	m.VolumeUID, m.ClaimUID = uuid(8), uuid(9)
	v := volumeIdentity{"cmotion-catalog", m.VolumeUID, m.ClaimUID}
	scope := &mountScope{Workers: map[string]string{"worker-a": tx, "worker-b": strings.Repeat("a", 64)},
		Volumes: map[string]volumeIdentity{"worker-a": v, "worker-b": v}}
	if requestMounts(s, m, scope, "local") {
		t.Fatal("retained implicitly")
	}
	m.RetainedClaimVersion, m.RetainedVolumeVersion = "v1", "v2"
	if !requestMounts(s, m, scope, "local") || requestMounts(s, m, scope, "nfs") {
		t.Fatal("incorrect retained profile")
	}
	scope.Volumes["worker-b"] = volumeIdentity{"cmotion-worker-b", uuid(10), uuid(11)}
	if requestMounts(s, m, scope, "local") {
		t.Fatal("standby instead of immutable claim")
	}
}

func TestRequestMustBindStagedCSIProvider(t *testing.T) {
	j := intent()
	j.Spec.Subject = nativejob.Subject{Kind: "StatefulSet", Ref: nativejob.Ref{Name: "store", UID: uuid(7)}}
	j.Spec.IncludeVolumes = true
	m := &j.Spec.Members[0]
	m.ClaimUID, m.VolumeUID = uuid(8), uuid(9)
	m.Disk = nativejob.DiskScope{DriverUID: uuid(10), AttachmentUID: uuid(11), SourceRegistrationUID: uuid(12), DestinationRegistrationUID: uuid(13), AccessMode: "ReadWriteOnce"}
	l := activeRequest(t, j)
	s := requestState()
	s.SubjectUID, s.Kind, s.Storage = uuid(7), "StatefulSet", "csi"
	v := volumeIdentity{nativejob.DiskVolume, m.VolumeUID, m.ClaimUID}
	receipts := []mountstate.Receipt{{Node: "worker-a", UID: uuid(5)}, {Node: "worker-b", UID: uuid(6)}}
	s.MountChecks = map[string][]mountstate.Receipt{"Preparing": receipts}
	s.MountScope = &mountScope{Workers: map[string]string{"worker-a": receipts[0].WorkerKey(), "worker-b": receipts[1].WorkerKey()},
		Volumes: map[string]volumeIdentity{"worker-a": v, "worker-b": v}, StageKey: guestDiskStage}
	disk := func(node, uid, attachment string) *csifence.Observation {
		p := diskObservation(node, uid, attachment, 1)
		p.Binding = csifence.Binding{Driver: nativejob.DiskDriver, DriverUID: uuid(10), StageKey: guestDiskStage,
			ClaimUID: m.ClaimUID, VolumeUID: m.VolumeUID, AccessMode: "ReadWriteOnce", FilesystemID: "fs",
			VolumeKey: fmt.Sprintf("%x", sha256.Sum256([]byte("vdisk.cmotion.test/cmotion-guest-disk/fs")))}
		p.Stage = &csifence.Stage{Key: guestDiskStage, Node: node}
		p.Provider.VolumeKey = p.Binding.VolumeKey
		p.Registrations = map[string]string{"worker-a": uuid(12) + "/worker-a", "worker-b": uuid(13) + "/worker-b"}
		return p
	}
	for _, edit := range []func(*csifence.Observation){
		func(p *csifence.Observation) { p.Stage = nil },
		func(p *csifence.Observation) { p.Registrations["worker-b"] = uuid(14) + "/worker-b" },
		func(p *csifence.Observation) { p.Binding.FilesystemID = "other" },
		func(p *csifence.Observation) { p.Binding.DriverUID = uuid(15) },
		func(p *csifence.Observation) { p.Binding.AccessMode = "ReadWriteOncePod" },
		func(p *csifence.Observation) { p.Attachments[0].UID = uuid(20) },
	} {
		s.CSISource = disk(s.Source.Node, s.Source.UID, uuid(11))
		edit(s.CSISource)
		if l.recordRequest(s) == nil {
			t.Fatal("foreign evidence accepted")
		}
	}
	s.CSISource = disk(s.Source.Node, s.Source.UID, uuid(11))
	if err := l.recordRequest(s); err != nil {
		t.Fatal(err)
	}
	o := owner{Storage: "csi", Kind: "StatefulSet", Task: task{Name: m.Name, UID: uuid(21), Node: "worker-b"},
		MountScope: s.MountScope, Publication: disk("worker-b", uuid(21), uuid(22))}
	if !requestOwnerDisk(j.Spec, o, true) || requestOwnerDisk(j.Spec, o, false) {
		t.Fatal("unverified destination owner")
	}
	o.Publication.Attachments[0].UID = m.Disk.AttachmentUID
	if requestOwnerDisk(j.Spec, o, true) {
		t.Fatal("reused attachment accepted")
	}
}
