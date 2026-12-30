//go:build cmotion_postexit

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/postexit"
)

func exitFixture(now int64) (ledger, postexit.Evidence) {
	e := postexit.Evidence{Action: postexit.Action, NamespaceUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", ServiceUID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
		SourceUID: "cccccccc-cccc-cccc-cccc-cccccccccccc", UID: "dddddddd-dddd-dddd-dddd-dddddddddddd",
		Name: "copy-111111111111", Tx: strings.Repeat("1", 64), ID: strings.Repeat("2", 64), Sandbox: strings.Repeat("3", 64), Digest: strings.Repeat("4", 64),
		StartedAt: (now - 120) * 1e9, FinishedAt: (now - 5) * 1e9, Status: "CONTAINER_EXITED/0", VerifiedLogs: true, RetryRefused: true, GateClosed: true, ServiceWithdrawn: true}
	queue := []member{{App: "solo", Tx: e.Tx, SourceUID: e.SourceUID, DestinationUID: e.UID}}
	l := ledger{Namespace: e.NamespaceUID, Seen: map[string]bool{e.Tx: true}, Owners: map[string]owner{}}
	for index, app := range []string{"memory", "web", "store"} {
		id := strings.Repeat([]string{"7", "8", "9"}[index], 64)
		queue = append(queue, member{App: app, Tx: id, DestinationUID: app})
		l.Owners[app] = owner{Task: task{UID: app, Node: "worker-a"}}
		l.Seen[id] = true
	}
	l.Current, _ = json.Marshal(map[string]string{"phase": "Committed", "namespace": l.Namespace, "tx": queue[3].Tx})
	l.Evacuations = []evacuation{{From: "worker-b", To: "worker-a", Clear: true, Completed: 4, Queue: queue}}
	identity := cristatus.Identity{UID: e.UID, ID: e.ID, Name: e.Name, IP: "10.10.0.9", Container: "catalog", Namespace: "motion-runtime",
		Handler: "cmotion", PID: 135, StartedAt: e.StartedAt, Image: postexit.Image, Sandbox: e.Sandbox, RuntimeVersion: "v2.1.4-k3s2", RuntimeType: "io.containerd.runc.v2"}
	run := strings.Repeat("5", 40)
	l.Owners["solo"] = owner{Kind: "Pod", Task: task{UID: e.UID, Name: e.Name, ID: e.ID, Node: "worker-a", Image: identity.Image, IP: identity.IP, Container: "catalog", QoS: "Burstable"},
		Routes: &routing{Dedicated: routeIdentity{UID: e.ServiceUID}}, Service: service{UID: e.ServiceUID}, RunID: run, Writes: 95,
		Origin:        origin{Hostname: "inventory-cache", UID: "original", ServiceUID: e.ServiceUID, RunID: run, ResidentSHA256: strings.Repeat("6", 64)},
		RestartPolicy: "Always", Storage: "none", CatalogDigest: e.Digest, CRI: identity, SubjectUID: e.SourceUID, PodRuntimeClass: &plan.Identity{Name: "cmotion"}}
	return l, e
}

func TestTerminalPermitBindsCompletedEvacuation(t *testing.T) {
	now := time.Now().Unix()
	for i, edit := range []func(*ledger, *postexit.Evidence){
		func(l *ledger, e *postexit.Evidence) { l.Evacuations[0].Clear = false },
		func(l *ledger, e *postexit.Evidence) { l.Evacuations[0].Completed-- },
		func(l *ledger, e *postexit.Evidence) { l.Evacuations[0].Queue[0].SourceUID = "different" },
		func(l *ledger, e *postexit.Evidence) { l.Current = nil },
		func(l *ledger, e *postexit.Evidence) { delete(l.Seen, e.Tx) },
		func(l *ledger, e *postexit.Evidence) { e.ServiceUID = "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee" },
		func(l *ledger, e *postexit.Evidence) { e.Digest = strings.Repeat("f", 64) },
		func(l *ledger, e *postexit.Evidence) { e.StartedAt++ },
		func(l *ledger, e *postexit.Evidence) { e.Sandbox = strings.Repeat("0", 64) },
		func(l *ledger, e *postexit.Evidence) { o := l.Owners["solo"]; o.CRI.Attempt++; l.Owners["solo"] = o },
		func(l *ledger, e *postexit.Evidence) {
			o := l.Owners["solo"]
			o.Storage = "local"
			l.Owners["solo"] = o
		},
		func(l *ledger, e *postexit.Evidence) {
			o := l.Owners["solo"]
			o.RestartPolicy = "Never"
			l.Owners["solo"] = o
		},
	} {
		l, e := exitFixture(now)
		edit(&l, &e)
		if err := l.sealExit(e, now); err == nil || l.PostExit != nil {
			t.Fatal("issued on mismatch", i)
		}
	}
}

func TestSealedLedgerNeverRenewsOrResumes(t *testing.T) {
	now := time.Now().Unix()
	l, e := exitFixture(now)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ownership.json")
	if err := migration.SaveJournal(path, l); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(e)
	req := func(out io.Writer) error { return run([]string{"after-exit", dir}, bytes.NewReader(b), out) }
	if err := req(rejectWriter{}); err != io.ErrClosedPipe {
		t.Fatal("response failed before durable seal", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &l) != nil || l.PostExit == nil || !l.PostExit.Valid(time.Now().Unix()) {
		t.Fatal("not sealed before reply", err)
	}
	var reply bytes.Buffer
	if err = req(&reply); err != nil {
		t.Fatal(err)
	}
	p, err := postexit.Decode[postexit.Permit](reply.Bytes())
	if err != nil || p != *l.PostExit {
		t.Fatal("changed reply")
	}
	if l.sealExit(e, p.Expires) == nil {
		t.Fatal("renewed permit")
	}
	e.FinishedAt++
	if l.sealExit(e, p.Issued) == nil {
		t.Fatal("changed evidence")
	}
	for _, args := range [][]string{{"record", dir}, {"evacuate", dir}, {"recover", dir, l.Evacuations[0].Queue[3].Tx}} {
		if err := run(args, bytes.NewReader(l.Current), io.Discard); err == nil || !strings.Contains(err.Error(), "lab has ended") {
			t.Fatal("retained a live owner")
		}
	}
}

type rejectWriter struct{}

func (rejectWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
