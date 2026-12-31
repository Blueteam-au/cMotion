// Command cmotion-decision serializes experimental native workload handoffs.
// A single trusted driver presents observations. This command owns durable
// decisions and checks evidence continuity, with no Kubernetes credentials.
package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csifence"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/nativejob"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/postexit"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

type owner struct {
	BenchmarkMiB                     int                     `json:",omitempty"`
	BenchmarkSHA256                  string                  `json:",omitempty"`
	ReservationAudit                 bool                    `json:",omitempty"`
	LocalPlacement                   *localproof.Placement   `json:",omitempty"`
	ClaimState                       *plan.ClaimState        `json:",omitempty"`
	CatalogDigest                    string                  `json:",omitempty"`
	RestartPolicy                    string                  `json:",omitempty"`
	PodRuntimeClass                  *plan.Identity          `json:",omitempty"`
	Origin                           origin                  `json:",omitzero"`
	LocalRoot                        string                  `json:",omitempty"`
	LocalBindings                    map[string]localBinding `json:",omitempty"`
	MountScope                       *mountScope             `json:",omitempty"`
	Routes                           *routing                `json:",omitempty"`
	SystemdCgroup                    bool                    `json:",omitempty"`
	CRI                              cristatus.Identity      `json:",omitzero"`
	Config                           *configuration          `json:",omitempty"`
	Share                            *csifence.Share         `json:",omitempty"`
	Control                          *control                `json:",omitempty"`
	Pool                             service                 `json:",omitzero"`
	Tree                             tasktree.Receipt        `json:",omitzero"`
	Placement                        *placementReceipt       `json:",omitempty"`
	Policy                           *workloadPolicy         `json:",omitempty"`
	Group                            *groupOwner             `json:",omitempty"`
	Task                             task
	Service                          service
	Kind, SubjectUID, Storage, RunID string
	Writes                           int64
	Publication                      *csifence.Observation `json:",omitempty"`
	Session                          string                `json:",omitempty"`
	SessionService                   sessionService        `json:",omitzero"`
}
type ledger struct {
	Request     *request           `json:",omitempty"`
	Requests    []nativejob.Object `json:",omitempty"`
	Submitting  string             `json:",omitempty"`
	PostExit    *postexit.Permit   `json:",omitempty"`
	Namespace   string
	Owners      map[string]owner
	Seen        map[string]bool
	Current     json.RawMessage
	Evacuations []evacuation `json:",omitempty"`
}

func pin(old, next json.RawMessage) error {
	var a, b map[string]json.RawMessage
	if json.Unmarshal(old, &a) != nil || json.Unmarshal(next, &b) != nil {
		return errors.New("invalid evidence")
	}
	for k, v := range a {
		switch k {
		case "group", "mountChecks", "nodeStats", "controllerChecks", "liveService", "reservationRoutes":
			if err := pin(v, b[k]); err != nil {
				return err
			}
			continue
		case "phase", "durationMs", "candidate", "rounds", "diskCopies", "dumpMs":
			continue
		}
		if !bytes.Equal(v, b[k]) {
			return fmt.Errorf("recorded evidence changed: %s", k)
		}
	}
	for _, key := range []string{"rounds", "diskCopies"} {
		if a[key] == nil {
			continue
		}
		var first, last []json.RawMessage
		if json.Unmarshal(a[key], &first) != nil || json.Unmarshal(b[key], &last) != nil || len(first) > len(last) {
			return errors.New("missing transfer receipts")
		}
		for i, v := range first {
			if !bytes.Equal(v, last[i]) {
				return errors.New("prior receipt changed")
			}
		}
	}
	return nil
}

func (l *ledger) record(next json.RawMessage) error {
	var n, s state
	if err := json.Unmarshal(next, &n); err != nil {
		return err
	}
	if l.Current != nil {
		if err := json.Unmarshal(l.Current, &s); err != nil {
			return err
		}
		if l.Namespace != n.Namespace || l.Owners == nil || !l.Seen[s.Tx] {
			return errors.New("different namespace or incomplete journal")
		}
	}
	previous, exists := l.Owners[n.App]
	if s.Phase == "Committed" || s.Phase == "RolledBack" || l.Current == nil {
		if err := n.start(); err != nil {
			return err
		}
		if !l.distinctMember(n) {
			return errors.New("conflicting replica, route or prior owner")
		}
		if l.Seen[n.Tx] {
			return errors.New("reused transaction")
		}
		if !n.continuesPlacement(previous, exists) {
			return localproof.ErrAffinity
		}
		if !exists && n.Origin != (origin{}) && n.Origin.UID != n.Source.UID {
			return errors.New("missing pre-existing Pod owner")
		}
		if exists && (previous.BenchmarkMiB != n.BenchmarkMiB || previous.BenchmarkSHA256 != n.BenchmarkSHA256) {
			return errors.New("recorded memory payload changed")
		}
		if exists && (previous.ReservationAudit != (n.ReservationRoutes != nil) || !sameClaim(n.Storage, previous.ClaimState, n.ClaimState) || previous.RestartPolicy != n.restartPolicy() || !previous.retainsReservation(n) || previous.Origin != n.Origin || !reflect.DeepEqual(l.currentRoutes(n.App, previous), n.sourceBinding()) ||
			previous.LocalRoot != n.LocalRoot || !reflect.DeepEqual(previous.LocalBindings, n.localBindings()) ||
			previous.Task != n.Source || previous.SystemdCgroup != n.SourceRuntime.SystemdCgroup || previous.CRI != n.SourceRuntime.CRI.Identity || previous.Service != n.Service || previous.Kind != n.Kind ||
			!reflect.DeepEqual(previous.MountScope, n.MountScope) || !reflect.DeepEqual(previous.Config, n.OriginalConfig) ||
			!reflect.DeepEqual(previous.Control, n.Control) || previous.Pool != n.pool() ||
			!reflect.DeepEqual(previous.Placement, n.OriginalPlacement) || !reflect.DeepEqual(previous.Policy, n.OriginalPolicy) || previous.Tree != n.SourceRuntime.Tree ||
			previous.Storage != n.Storage || n.Kind != "Pod" && previous.SubjectUID != n.SubjectUID ||
			!reflect.DeepEqual(n.ShareSource, previous.Share) || !reflect.DeepEqual(n.CSISource, previous.Publication) || n.DirectTCP != (previous.Session != "") ||
			n.SessionService != previous.SessionService || !previous.Group.matches(n.Group)) {
			return errors.New("recorded owner, workload or Service changed")
		}
		if l.Current == nil {
			l.Namespace = n.Namespace
			l.Owners = map[string]owner{}
			l.Seen = map[string]bool{}
		}
		l.Seen[n.Tx] = true
	} else {
		if s.Phase == "Evicting" && s.WitnessEviction && (n.Phase != "Evicted" || l.Submitting != s.Tx) {
			return errors.New("unconfirmed independent eviction")
		}
		if err := s.advance(n); err != nil {
			return err
		}
		if err := pin(l.Current, next); err != nil {
			return err
		}
	}
	if exists && n.Phase == "Freezing" && (previous.RunID != n.Before.RunID || previous.Writes > n.Before.Count ||
		previous.Session != n.Before.Session || !previous.Group.continues(n.Group)) {
		return errors.New("process or write history changed between moves")
	}
	if err := l.recordRequest(n); err != nil {
		return err
	}
	if e := l.active(); e != nil {
		if err := e.advance(n); err != nil {
			return err
		}
	}
	if n.Phase == "Committed" || n.Phase == "RolledBack" {
		identity := n.SourceRuntime.CRI.Identity
		current, publication, share := n.Source, n.CSISource, n.ShareSource
		localRoot := n.LocalRoot
		if n.Phase == "Committed" {
			if n.Storage == "local" {
				if n.LocalActivated == nil {
					return errors.New("missing final local owner")
				}
				localRoot = n.LocalActivated.Target.Identity
			}
			identity = n.DestinationRuntime.CRI.Identity
			current, publication, share = n.Destination, n.CSITarget, n.ShareTarget
		}
		var catalogDigest string
		if postexit.Enabled && n.Phase == "Committed" && n.restartPolicy() == "Always" && n.Source.Container == "catalog" && n.SourceRetired {
			catalogDigest = n.Profile.Digest
		}
		l.Owners[n.App] = owner{ReservationAudit: n.ReservationRoutes != nil, LocalPlacement: n.committedPlacement(), ClaimState: n.ClaimState, CatalogDigest: catalogDigest, RestartPolicy: n.restartPolicy(), PodRuntimeClass: n.reservationClass(), Origin: n.Origin, LocalRoot: localRoot, LocalBindings: n.localBindings(), MountScope: n.MountScope, Routes: n.sourceBinding(), SystemdCgroup: n.SourceRuntime.SystemdCgroup, CRI: identity, Task: current, Service: n.Service, Control: n.Control, Pool: n.pool(), Kind: n.Kind, SubjectUID: n.SubjectUID,
			BenchmarkMiB: n.BenchmarkMiB, BenchmarkSHA256: n.BenchmarkSHA256,
			Storage: n.Storage, RunID: n.Before.RunID, Writes: n.Resumed.Count, Publication: publication, Share: share,
			Session: n.Before.Session, SessionService: n.SessionService, Group: n.groupOwner(), Policy: n.OriginalPolicy, Placement: n.OriginalPlacement,
			Tree: n.SourceRuntime.Tree, Config: n.OriginalConfig}
	}
	l.Current = next
	return nil
}

const maxRecord = 1 << 20

// A private, sequential pipe amortizes executable startup. Each complete
// line still goes through the normal lock, read, validation and synced
// rename. An interrupted line is never a record. A lost reply requires
// recovery from the journal, never an automatic retry.
func recordStream(dir string, in io.Reader, out io.Writer) error {
	rd := bufio.NewReaderSize(in, maxRecord+1)
	for {
		frame, err := rd.ReadSlice('\n')
		if err == io.EOF && len(frame) == 0 {
			return nil
		}
		if err != nil || len(frame) < 2 {
			return errors.New("invalid or incomplete record frame")
		}
		data := frame[:len(frame)-1]
		if err := run([]string{"record", dir}, bytes.NewReader(data), io.Discard); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(out, "%x\n", sha256.Sum256(data)); err != nil {
			return err
		}
	}
}

func run(args []string, in io.Reader, out io.Writer) error {
	if len(args) == 2 && args[0] == "record-stream" && filepath.IsAbs(args[1]) {
		return recordStream(args[1], in, out)
	}
	observing := len(args) == 2 && (args[0] == "record" || args[0] == "evacuate" || postexit.Enabled && args[0] == "after-exit")
	addressed := len(args) == 3 && (args[0] == "recover" || args[0] == "witness-eviction" || args[0] == "pv-affinity" || args[0] == "prepare-pod" || args[0] == "audit-service") && txID.MatchString(args[2])
	requesting := len(args) == 3 && (args[0] == "start-request" || args[0] == "finish-request") && nativejob.ValidName(args[2])
	if !observing && !addressed && !requesting || !filepath.IsAbs(args[1]) {
		return errors.New("expected record DIR, record-stream DIR, evacuate DIR, start-request DIR NAME, finish-request DIR NAME, prepare-pod DIR TX, pv-affinity DIR TX, audit-service DIR TX, recover DIR TX or witness-eviction DIR TX")
	}
	dir := args[1]
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return errors.New("expected private journal directory")
	}
	lock, err := migration.LockController(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	path := filepath.Join(dir, "ownership.json")
	var l ledger
	data, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(data, &l); err != nil || !l.hasHistory() {
			return errors.New("invalid ownership journal")
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if l.PostExit != nil && args[0] != "after-exit" {
		return errors.New("this lab has ended and no longer has a live catalog owner")
	}
	if l.Submitting != "" {
		return errors.New("unresolved eviction submission, do not retry the request or release either side")
	}
	if args[0] == "audit-service" {
		return l.auditService(args[2], in, out)
	}
	if args[0] == "pv-affinity" {
		return l.affinity(args[2], in, out)
	}
	if args[0] == "prepare-pod" {
		return l.preparePod(args[2], in, out)
	}
	if args[0] == "witness-eviction" {
		return l.witnessEviction(path, args[2], in, out)
	}
	if args[0] == "recover" {
		var current state
		if err = json.Unmarshal(l.Current, &current); err != nil || current.Tx != args[2] || !l.Seen[current.Tx] || l.Namespace != current.Namespace {
			return errors.New("no matching recovery decision")
		}
		action, err := current.recovery()
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(map[string]any{"action": action, "journal": l.Current})
	}
	data, err = io.ReadAll(io.LimitReader(in, maxRecord+1))
	if err != nil || len(data) > maxRecord {
		return errors.New("invalid journal size")
	}
	if requesting {
		var j nativejob.Object
		if json.Unmarshal(data, &j) != nil || !j.Valid() || args[2] != j.Metadata.Name {
			return errRequest
		}
		progress, err := l.requestTransition(j, args[0] == "finish-request")
		if err != nil {
			return err
		}
		if err = migration.SaveJournal(path, l); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(progress)
	}
	if args[0] == "after-exit" {
		evidence, err := postexit.Decode[postexit.Evidence](data)
		if err != nil {
			return err
		}
		if err = l.sealExit(evidence, time.Now().Unix()); err != nil {
			return err
		}
		if err = migration.SaveJournal(path, l); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(l.PostExit)
	}
	if args[0] == "evacuate" {
		var req observation
		if err := json.Unmarshal(data, &req); err != nil {
			return err
		}
		e, err := l.observe(req)
		if err != nil {
			return err
		}
		if err := migration.SaveJournal(path, l); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(e)
	}
	var raw bytes.Buffer
	if err = json.Compact(&raw, data); err != nil {
		return err
	}
	if err = l.record(raw.Bytes()); err != nil {
		return err
	}
	return migration.SaveJournal(path, l)
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
