package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/internal/migration"
)

func driverRecord(s state) []byte {
	raw, _ := json.Marshal(s)
	for _, name := range []string{"Phase", "Rounds"} {
		raw = bytes.ReplaceAll(raw, []byte(`"`+name+`":`), []byte(`"`+strings.ToLower(name)+`":`))
	}
	return raw
}

func TestStreamSavesEachRecord(t *testing.T) {
	s := fresh()
	first := driverRecord(s)
	transition(t, &s, "Copying", func(n *state) { n.Rounds = []layer{{Layer: "initial", Digest: tx, Bytes: 12}} })
	second := driverRecord(s)
	dir := filepath.Join(t.TempDir(), "authority")
	args := []string{"record-stream", dir}
	var ack bytes.Buffer
	frame := fmt.Sprintf("%s\n%s\n", first, second)
	if err := run(args, strings.NewReader(frame), &ack); err != nil ||
		ack.String() != fmt.Sprintf("%x\n%x\n", sha256.Sum256(first), sha256.Sum256(second)) {
		t.Fatal(ack.String(), err)
	}
	file := filepath.Join(dir, "ownership.json")
	saved, err := os.ReadFile(file)
	var l ledger
	if err != nil || json.Unmarshal(saved, &l) != nil || !bytes.Equal(l.Current, second) {
		t.Fatal("last acknowledged record missing")
	}
	for _, bad := range []string{frame, string(second), "\n", "{}\n", strings.Repeat(" ", maxRecord+1) + "\n"} {
		ack.Reset()
		if run(args, strings.NewReader(bad), &ack) == nil || ack.Len() != 0 {
			t.Fatal("acknowledged invalid record")
		}
		if actual, err := os.ReadFile(file); err != nil || !bytes.Equal(saved, actual) {
			t.Fatal("changed ledger after refusal")
		}
	}
}

func TestStreamRequiresLockAndDurability(t *testing.T) {
	raw, _ := json.Marshal(fresh())
	line := string(raw) + "\n"
	dir := filepath.Join(t.TempDir(), "authority")
	lock, err := migration.LockController(dir)
	if err != nil {
		t.Fatal(err)
	}
	var ack bytes.Buffer
	if recordStream(dir, strings.NewReader(line), &ack) == nil || ack.Len() != 0 {
		t.Fatal("concurrent writer")
	}
	lock.Close()
	if recordStream(dir, strings.NewReader(string(raw)), &ack) == nil || ack.Len() != 0 {
		t.Fatal("saved unterminated record")
	}
	if _, err := os.Stat(filepath.Join(dir, "ownership.json")); !os.IsNotExist(err) {
		t.Fatal("unexpected journal")
	}
	r, w := io.Pipe()
	r.Close()
	defer w.Close()
	if recordStream(dir, strings.NewReader(line), w) == nil {
		t.Fatal("lost acknowledgement not reported")
	}
	if run([]string{"record", dir}, bytes.NewReader(raw), io.Discard) == nil {
		t.Fatal("accepted replay after lost acknowledgement")
	}
	saved, err := os.ReadFile(filepath.Join(dir, "ownership.json"))
	var l ledger
	if err != nil || json.Unmarshal(saved, &l) != nil || !bytes.Equal(l.Current, raw) {
		t.Fatal("broken reply lost the durable decision", err)
	}
}

func TestBenchmarkMemoryProof(t *testing.T) {
	sum := strings.Repeat("5", 64)
	s := state{App: "solo", Kind: "Pod", Storage: "none", DirectCRI: true, ServiceIsolation: true, RuntimeFirst: true,
		DirtyPages: true, BenchmarkSHA256: sum, Source: task{Container: "redis"}}
	w := witness{MemorySHA256: sum}
	if !s.benchmarkMatches(w) || s.benchmarkMatches(witness{}) || s.benchmarkMatches(witness{MemorySHA256: strings.Repeat("6", 64)}) {
		t.Fatal("speed fixture lacks a pinned memory checksum")
	}
	for _, edit := range []func(*state){
		func(s *state) { s.Storage = "local" }, func(s *state) { s.ServiceIsolation = false }, func(s *state) { s.Kind = "Deployment" },
		func(s *state) { s.Source.Container = "catalog" }, func(s *state) { s.Origin.UID = "other" },
		func(s *state) { s.DirtyPages = false }, func(s *state) { s.RuntimeFirst = false }, func(s *state) { s.DirectCRI = false },
		func(s *state) { s.BenchmarkSHA256 = "" }, func(s *state) { s.BenchmarkMiB = 15 },
	} {
		changed := s
		edit(&changed)
		if changed.benchmarkMatches(w) {
			t.Fatal("unexpected benchmark proof outside speed fixture")
		}
	}
	if !(state{}).benchmarkMatches(witness{}) {
		t.Fatal("unrelated journal refused")
	}
}

func TestLargeMemoryBound(t *testing.T) {
	s := state{App: "solo", Kind: "Pod", Storage: "none", DirectCRI: true, ServiceIsolation: true, RuntimeFirst: true,
		DirtyPages: true, BenchmarkSHA256: strings.Repeat("5", 64), Source: task{Container: "redis"},
		Rounds: []layer{{Layer: "initial", Method: "pre-dump", PageBytes: 25 << 20, Bytes: 4096, Digest: tx}}}
	if !s.validTracking() {
		t.Fatal("larger initial copy refused")
	}
	s.BenchmarkMiB = 16
	s.Rounds[0].PageBytes = 48 << 20
	if !s.validTracking() {
		t.Fatal("16 MiB initial copy refused")
	}
	s.Rounds[0].PageBytes = 65 << 20
	if s.validTracking() {
		t.Fatal("over-limit initial copy accepted")
	}
	s.BenchmarkMiB = 4
	s.Rounds[0].PageBytes = 25 << 20
	for _, change := range []func(*state){
		func(x *state) { x.BenchmarkSHA256 = "" },
		func(x *state) { x.Rounds[0].PageBytes = 37 << 20 },
		func(x *state) {
			x.Rounds = append(x.Rounds, layer{Layer: "delta", Method: "pre-dump", PageBytes: 25 << 20, ParentDigest: tx, Digest: src.ID})
		},
	} {
		other := s
		other.Rounds = append([]layer(nil), s.Rounds...)
		change(&other)
		if other.validTracking() {
			t.Fatal("oversize tracked upload")
		}
	}
	normal := fresh()
	changed := normal
	changed.Phase = "Copying"
	changed.Rounds = []layer{{Layer: "initial", Digest: tx, Bytes: 12}}
	changed.BenchmarkSHA256 = s.BenchmarkSHA256
	if normal.advance(changed) == nil || changed.start() == nil {
		t.Fatal("late or invalid payload")
	}
}

func TestNextMoveKeepsMemoryPayload(t *testing.T) {
	s := fresh()
	prior := owner{Task: s.Source, Service: s.Service, Kind: s.Kind, Storage: s.Storage, SubjectUID: s.SubjectUID}
	record := func(prev owner) error {
		l := ledger{Owners: map[string]owner{s.App: prev}}
		return l.record(driverRecord(s))
	}
	if err := record(prior); err != nil {
		t.Fatal(err)
	}
	prior.BenchmarkSHA256 = strings.Repeat("5", 64)
	prior.BenchmarkMiB = 16
	if err := record(prior); err == nil {
		t.Fatal("recorded memory test silently removed")
	}
}

func TestBulkTrackingAndCompleteScan(t *testing.T) {
	sum := strings.Repeat("5", 64)
	pages := int64(1024 << 20)
	s := state{
		App: "solo", Kind: "Pod", Storage: "none", DirectCRI: true, ServiceIsolation: true, RuntimeFirst: true, DirtyPages: true,
		Source: task{Container: "redis"}, Phase: "Committed", DurationMs: 24000,
		BenchmarkMiB: 1024, BenchmarkSHA256: sum, BenchmarkVerifiedSHA256: sum, BenchmarkScanMs: 1450,
		Rounds: []layer{
			{Layer: "initial", Method: "pre-dump", Bytes: pages + 4096, PageBytes: pages, FSVerity: true, Digest: tx},
			{Layer: "delta", Method: "pre-dump", Bytes: 4096, PageBytes: 4096, ParentDigest: tx, Digest: src.ID},
			{Layer: "final", Method: "incremental", Bytes: 4096, PageBytes: 4096, ParentDigest: src.ID, Digest: sum, Packed: true, Primed: true},
		},
	}
	fits := func(other state) bool { return other.validTracking() && other.validBenchmark() }
	if !fits(s) {
		t.Fatal("valid 1 GiB handoff refused")
	}
	for name, mutate := range map[string]func(*state){
		"absent scan":        func(o *state) { o.BenchmarkVerifiedSHA256 = "" },
		"wrong scan":         func(o *state) { o.BenchmarkVerifiedSHA256 = tx },
		"no time":            func(o *state) { o.BenchmarkScanMs = 0 },
		"long scan":          func(o *state) { o.BenchmarkScanMs = o.DurationMs },
		"early scan":         func(o *state) { o.Phase = "Activating" },
		"insufficient pages": func(o *state) { o.Rounds[0].PageBytes -= 4096 },
		"oversized": func(o *state) {
			o.Rounds[0].PageBytes = 1536<<20 + 4096
			o.Rounds[0].Bytes = o.Rounds[0].PageBytes + 4096
		},
		"empty metadata":     func(o *state) { o.Rounds[0].Bytes = pages },
		"metadata overflow":  func(o *state) { o.Rounds[0].Bytes = pages + (9 << 20) + 1 },
		"large delta":        func(o *state) { o.Rounds[1].PageBytes = (24 << 20) + 4096 },
		"large final":        func(o *state) { o.Rounds[2].PageBytes = (24 << 20) + 4096 },
		"delta seal":         func(o *state) { o.Rounds[1].FSVerity = true },
		"early pack":         func(o *state) { o.Rounds[1].Packed = true },
		"pack without seal":  func(o *state) { o.Rounds[0].FSVerity = false },
		"prime without pack": func(o *state) { o.Rounds[2].Packed = false },
		"untracked":          func(o *state) { o.DirtyPages = false },
	} {
		other := s
		other.Rounds = append([]layer(nil), s.Rounds...)
		mutate(&other)
		if fits(other) {
			t.Error("accepted", name)
		}
	}
	large := s
	large.Rounds = append([]layer(nil), s.Rounds...)
	large.BenchmarkMiB = 2048
	for _, trial := range []struct {
		pages         int64
		sealed, valid bool
	}{
		{2048 << 20, true, true}, {3072 << 20, true, true}, {2048 << 20, false, false}, {3072<<20 + 4096, true, false}, {2048<<20 - 4096, true, false},
	} {
		r := &large.Rounds[0]
		r.PageBytes, r.Bytes, r.FSVerity = trial.pages, trial.pages+4096, trial.sealed
		if fits(large) != trial.valid {
			t.Errorf("2 GiB bounds %+v", trial)
		}
	}
	s.BenchmarkMiB = 512
	s.Phase = "SandboxReady"
	s.BenchmarkVerifiedSHA256 = ""
	s.BenchmarkScanMs = 0
	s.Rounds = s.Rounds[:2]
	if !fits(s) {
		t.Fatal("required scan before restore")
	}
}

// The private journals are optional. Revalidate their actual receipts,
// without attempting to reconstruct any intermediate decision records.
func TestRecordedBulkHandoffs(t *testing.T) {
	dir := os.Getenv("CMOTION_BULK_PROOF")
	if dir == "" {
		t.Skip("requires collected bulk speed receipts")
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*-solo", "journal.json"))
	if err != nil || len(paths) < 2 || len(paths) > 6 || len(paths)%2 != 0 {
		t.Fatal("use a completed trial")
	}
	for i, path := range paths {
		raw, err := os.ReadFile(path)
		var s state
		if err != nil || json.Unmarshal(raw, &s) != nil || s.Phase != "Committed" || s.BenchmarkMiB < 512 || len(s.Rounds) != 3 ||
			!s.validTracking() || !s.benchmarkMatches(s.Before) || !s.benchmarkMatches(s.After) {
			t.Fatalf("invalid recorded proof at position %d", i)
		}
	}
}
