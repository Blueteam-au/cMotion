package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

func templateFixture(t *testing.T) (state, string) {
	t.Helper()
	s := importedPod()
	dry, _ := reservationPair()
	s.PodPreview = dry.PodPreview
	s.PodPreview.RestartPolicy = "Never"
	s.SourceRoutes.Services[0].Service.Name = "front-proxy"
	s.App = "solo"
	s.Source.Container, s.SourceRuntime.CRI.Container = "server", "server"
	s.Origin.HTTP = httpWitness{"server", s.Source.Image, 4}
	s.Origin.Hostname = "db"
	s.Origin.Template = templateBinding{s.Source.Name, "front-proxy"}
	s.GuardedRestore, s.LayoutAudited = true, true
	s.Origin.Layout, s.SourceRuntime.Layout = tx, tx
	if err := s.start(); err != nil {
		t.Fatal(err)
	}
	for _, pass := range []string{"initial", "delta"} {
		transition(t, &s, "Copying", func(n *state) { n.Rounds = append(n.Rounds, layer{Layer: pass, Digest: tx, Bytes: 20}) })
	}
	raw := fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod",
        "metadata":{"namespace":"motion-runtime","name":"original","uid":%q,"resourceVersion":"111",
        "labels":{"team":"green","endpoint":"orders"},"annotations":{"trial.example.org/free":"string"}},
        "spec":{"nodeName":"a","hostname":"db","restartPolicy":"Never","schedulerName":"default-scheduler",
        "automountServiceAccountToken":false,"enableServiceLinks":false,"containers":[
          {"name":"server","image":%q,"env":[{"name":"EXAMPLE","value":"private-value"}]}]},
        "status":{"phase":"Running","qosClass":"Burstable","podIP":"10.0.0.1","podIPs":[{"ip":"10.0.0.1"}],
        "conditions":[{"type":"Ready","status":"True"},{"type":"ContainersReady","status":"True"}],
        "containerStatuses":[{"name":"server","imageID":%q,"containerID":"containerd://%s","ready":true,
        "restartCount":0,"state":{"running":{"startedAt":%q}}}]}}`, s.Source.UID, s.Source.Image, s.Source.Image, s.Source.ID,
		time.Unix(0, s.SourceRuntime.CRI.StartedAt).UTC().Format(time.RFC3339))
	return s, raw
}

func templateLedger(t *testing.T, s state) ledger {
	t.Helper()
	o := plan.OCIPlan{Facts: ocistatus.Facts{ImageSource: "digest", ExecutionLayout: true, SandboxLayout: true,
		NonRoot: true, ReadOnlyRoot: true, NoNewPrivileges: true, NoCapabilities: true, QoS: s.Source.QoS},
		AccountMatch: true, ImageMatch: true, VolumeMatch: true, QoSMatch: true}
	raw, err := json.Marshal(struct {
		state
		CRIPreview map[string]string
		OCIPreview map[string]plan.OCIPlan
	}{s, map[string]string{"server": "match"}, map[string]plan.OCIPlan{"server": o}})
	if err != nil {
		t.Fatal(err)
	}
	return ledger{Namespace: s.Namespace, Owners: map[string]owner{}, Seen: map[string]bool{tx: true}, Current: raw}
}

func TestPrepareLivePod(t *testing.T) {
	s, raw := templateFixture(t)
	l := templateLedger(t, s)
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "ownership.json")
	if err := migration.SaveJournal(path, l); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	args := []string{"prepare-pod", root, tx}
	if err := run(args, strings.NewReader(raw), &out); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) || bytes.Contains(after, []byte("private-value")) {
		t.Fatal("changed journal or recorded private data")
	}
	candidate, err := replacement.Build([]byte(raw), replacement.Source{Name: s.Source.Name, Namespace: "motion-runtime",
		UID: s.Source.UID, Version: "111", Node: "a", Container: "server", Image: s.Source.Image, RestartPolicy: "Never"}, "b", "copy-"+tx[:12])
	if err != nil {
		t.Fatal(err)
	}
	expected, err := candidate.Request()
	if err != nil || !bytes.Equal(out.Bytes(), expected) || !strings.Contains(out.String(), "private-value") {
		t.Fatal("live manifest differs from admission request")
	}
	file, err := os.CreateTemp(root, "out")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if run(args, strings.NewReader(raw), file) == nil {
		t.Fatal("allowed regular-file output")
	}
	if info, err := file.Stat(); err != nil || info.Size() != 0 {
		t.Fatal("private output escaped")
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	if !pipe(reader) || !pipe(writer) {
		t.Fatal("anonymous pipes refused")
	}
}

func TestRefuseChangedLivePod(t *testing.T) {
	s, raw := templateFixture(t)
	l := templateLedger(t, s)
	for _, v := range [][2]string{
		{"111", "112"}, {"Burstable", "Guaranteed"}, {"ContainersReady", "other"}, {"Running", "Pending"},
		{"10.0.0.1", "10.0.0.2"}, {"containerd://", "other://"}, {"db", "unexpected"},
		{`"restartCount":0`, `"restartCount":1`}, {`"ready":true`, `"ready":false`}, {`"startedAt"`, `"changed"`},
		{`"imageID"`, `"other"`}, {`"nodeName":"a"`, `"nodeName":"b"`}, {`"nodeName"`, `"hostPID":true,"nodeName"`},
	} {
		changed := strings.Replace(raw, v[0], v[1], 1)
		var out bytes.Buffer
		if changed == raw || l.preparePod(tx, strings.NewReader(changed), &out) == nil || out.Len() != 0 {
			t.Fatal("allowed a changed Pod or exposed data", v[0])
		}
	}
	for i, alter := range []func(*state){
		func(n *state) { n.Phase = "Reserved" }, func(n *state) { n.Rounds = n.Rounds[:1] },
		func(n *state) { n.GuardedRestore = false }, func(n *state) { n.Origin.Template = templateBinding{} },
		func(n *state) { n.Origin.Template.Service = "solo" }, func(n *state) { n.Origin.HTTP = httpWitness{} },
		func(n *state) { n.Origin.Template.Pod = "another" }, func(n *state) { n.Origin.Hostname = "other" },
		func(n *state) { n.SourceRuntime.CRI.StartedAt += int64(time.Second) }, func(n *state) { n.PodPreview = nil },
		func(n *state) { n.Profile.LocalPV = "unexpected"; n.Storage = "local" },
	} {
		m := s
		alter(&m)
		old := templateLedger(t, m)
		var out bytes.Buffer
		if old.preparePod(tx, strings.NewReader(raw), &out) == nil || out.Len() != 0 {
			t.Fatal("allowed changed transaction", i)
		}
	}
	l.Current = bytes.Replace(l.Current, []byte(`"volumeMatch":true`), []byte(`"volumeMatch":false`), 1)
	var out bytes.Buffer
	if l.preparePod(tx, strings.NewReader(raw), &out) == nil || out.Len() != 0 {
		t.Fatal("accepted changed OCI preview")
	}
}

func TestTemplateBoundToAdmittedPod(t *testing.T) {
	s, _ := templateFixture(t)
	_, live := reservationPair()
	n := s
	n.Phase = "Reserved"
	n.Candidate = live.Candidate
	n.PodReservation = live.PodReservation
	n.PodReservation.RestartPolicy = "Never"
	if s.advance(n) == nil {
		t.Fatal("reservation without live preparation")
	}
	n.LiveTemplate = &templateReceipt{SourceVersion: s.PodPreview.Source.Version, Name: n.Candidate.Name, SelectorTerms: 2}
	if err := s.advance(n); err != nil {
		t.Fatal(err)
	}
	for _, damage := range []func(*templateReceipt){
		func(r *templateReceipt) { r.SourceVersion = "wrong" }, func(r *templateReceipt) { r.Name = "wrong" }, func(r *templateReceipt) { r.SelectorTerms = 0 },
	} {
		v := *n.LiveTemplate
		damage(&v)
		altered := n
		altered.LiveTemplate = &v
		if s.advance(altered) == nil {
			t.Fatal("accepted a stale or foreign template")
		}
	}
}
