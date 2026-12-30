package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/internal/migration"
)

func evictionSetup(t *testing.T) (string, evictionReceipt) {
	t.Helper()
	s := restartableTrial("Evicting")
	s.WitnessEviction, s.ToFrozenMS = true, 500
	s.App, s.Source.Name, s.SourceRuntime.CRI.Name = "memory", "memory", "memory"
	s.PodPreview.Source.Name, s.PodReservation.Source.Name, s.PodEviction.Name = s.App, s.App, s.App
	s.Source.Node, s.Target = "worker-a", "worker-b"
	s.Before.Hostname, s.SourceRoutes.Services[0].Service.Name = s.App, s.App
	if !s.validPodScope() {
		t.Fatal("invalid test reservation")
	}
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]json.RawMessage
	if err = json.Unmarshal(data, &obj); err != nil {
		t.Fatal(err)
	}
	delete(obj, "DestinationRuntime")
	obj["phase"] = obj["Phase"]
	delete(obj, "Phase")
	data, err = json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	var check state
	if err := json.Unmarshal(data, &check); err != nil || !check.validPodScope() {
		t.Fatal("unusable reservation", err)
	}
	dir := filepath.Join(t.TempDir(), "lab")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	l := ledger{Namespace: s.Namespace, Owners: map[string]owner{}, Seen: map[string]bool{tx: true}, Current: data}
	if err := migration.SaveJournal(filepath.Join(dir, "ownership.json"), l); err != nil {
		t.Fatal(err)
	}
	return dir, evictionReceipt{s.evictionOrder(), "v1", "Status", "Success", 201, 551230}
}

func readEvictionLedger(t *testing.T, dir string) ledger {
	t.Helper()
	var l ledger
	data, err := os.ReadFile(filepath.Join(dir, "ownership.json"))
	if err != nil || json.Unmarshal(data, &l) != nil {
		t.Fatal("missing ledger", err)
	}
	return l
}

type noAck struct{ bytes.Buffer }

func (w *noAck) Write(b []byte) (int, error) {
	if w.Len() > 0 {
		return 0, errors.New("lost final reply")
	}
	return w.Buffer.Write(b)
}

func TestIndependentEviction(t *testing.T) {
	dir, r := evictionSetup(t)
	first := readEvictionLedger(t, dir)
	var record map[string]json.RawMessage
	if err := json.Unmarshal(first.Current, &record); err != nil {
		t.Fatal(err)
	}
	record["phase"] = json.RawMessage(`"Evicted"`)
	record["podEvicted"] = json.RawMessage("true")
	record["toPodEvictedMs"] = json.RawMessage("551.23")
	record["evictionReceipt"], _ = json.Marshal(r)
	forged, _ := json.Marshal(record)
	if run([]string{"record", dir}, bytes.NewReader(forged), io.Discard) == nil {
		t.Fatal("bypassed independent decision")
	}
	if run([]string{"witness-eviction", dir, src.ID}, bytes.NewReader(nil), io.Discard) == nil ||
		readEvictionLedger(t, dir).Submitting != "" {
		t.Fatal("unrelated transaction consumed permit")
	}
	receipt, _ := json.Marshal(r)
	for _, loseReply := range []bool{false, true} {
		dir, _ = evictionSetup(t)
		var ack bytes.Buffer
		var sink io.Writer = &ack
		if loseReply {
			sink = &noAck{}
		}
		args := []string{"witness-eviction", dir, tx}
		err := run(args, bytes.NewReader(receipt), sink)
		if loseReply != (err != nil) {
			t.Fatal(loseReply, err)
		}
		if !loseReply {
			d := json.NewDecoder(&ack)
			var order evictionOrder
			var response map[string]string
			if d.Decode(&order) != nil || order != r.Order || d.Decode(&response) != nil ||
				response["tx"] != tx || response["phase"] != "Evicted" {
				t.Fatal("wrong order or acknowledgement")
			}
		}
		var result bytes.Buffer
		var got struct {
			Action  string
			Journal state
		}
		if err := run([]string{"recover", dir, tx}, nil, &result); err != nil || json.Unmarshal(result.Bytes(), &got) != nil ||
			got.Action != "complete-eviction" || got.Journal.SourceRetired || got.Journal.EvictionReceipt == nil ||
			*got.Journal.EvictionReceipt != r || readEvictionLedger(t, dir).Submitting != "" {
			t.Fatal("invalid recovery", err)
		}
		if run(args, bytes.NewReader(receipt), io.Discard) == nil {
			t.Fatal("replayed eviction")
		}
		got.Journal.EvictionReceipt.Order.CandidateID = src.ID
		if _, err = got.Journal.recovery(); err == nil {
			t.Fatal("reused for another candidate")
		}
	}
}

func TestEvictionWitnessUncertain(t *testing.T) {
	for i, damage := range []func(*evictionReceipt){
		func(r *evictionReceipt) { r.Order.Tx = dst.ID },
		func(r *evictionReceipt) { r.Order.NamespaceUID = "other" },
		func(r *evictionReceipt) { r.Order.Source.Version = "old" },
		func(r *evictionReceipt) { r.Order.Source.UID = "replacement" },
		func(r *evictionReceipt) { r.Order.ContainerID = dst.ID },
		func(r *evictionReceipt) { r.Order.CandidateUID = "other" },
		func(r *evictionReceipt) { r.Order.FinalDigest = dst.ID },
		func(r *evictionReceipt) { r.APIVersion = "policy/v1" },
		func(r *evictionReceipt) { r.Kind = "Eviction" },
		func(r *evictionReceipt) { r.Status = "Failure" },
		func(r *evictionReceipt) { r.Code = 429 },
		func(r *evictionReceipt) { r.ElapsedUS = 500000 },
	} {
		dir, r := evictionSetup(t)
		damage(&r)
		data, _ := json.Marshal(r)
		t.Run(string(rune('a'+i)), func(t *testing.T) { verifyHeld(t, dir, data) })
	}
	for _, bad := range []string{"", "null", "{}", strings.Repeat("x", 4097), `{"code":0,"code":201}`} {
		dir, _ := evictionSetup(t)
		verifyHeld(t, dir, []byte(bad))
	}
}

func verifyHeld(t *testing.T, dir string, data []byte) {
	t.Helper()
	var out bytes.Buffer
	args := []string{"witness-eviction", dir, tx}
	if run(args, bytes.NewReader(data), &out) == nil || bytes.Count(out.Bytes(), []byte("\n")) != 1 ||
		readEvictionLedger(t, dir).Submitting != tx {
		t.Fatal("missing durable uncertainty marker")
	}
	for _, retry := range [][]string{args, {"recover", dir, tx}, {"record", dir}, {"evacuate", dir}} {
		out.Reset()
		if err := run(retry, bytes.NewReader(nil), &out); err == nil || !strings.Contains(err.Error(), "unresolved") || out.Len() != 0 {
			t.Fatal("retried or released an uncertain request", retry, err)
		}
	}
}

// Use two pipes to exercise the actual duplex protocol. Authorization must
// be readable before the client sends a byte. Simulate its death by EOF.
func TestEvictionOrderIsDurableBeforeReply(t *testing.T) {
	dir, r := evictionSetup(t)
	args := []string{"witness-eviction", dir, tx}
	replies, submit := io.Pipe()
	orders, emit := io.Pipe()
	defer submit.Close()
	defer orders.Close()
	done := make(chan error, 1)
	go func() {
		done <- run(args, replies, emit)
		emit.Close()
		replies.Close()
	}()
	var order evictionOrder
	if err := json.NewDecoder(orders).Decode(&order); err != nil || order != r.Order ||
		readEvictionLedger(t, dir).Submitting != tx {
		t.Fatal("request issued without durable intent", err)
	}
	var out bytes.Buffer
	if run(args, bytes.NewReader(nil), &out) == nil || out.Len() != 0 {
		t.Fatal("another submitter acquired the order")
	}
	submit.Close()
	if err := <-done; err == nil || readEvictionLedger(t, dir).Submitting != tx {
		t.Fatal("lost response released a fence")
	}
}

func TestEvictionReceiptWireFormat(t *testing.T) {
	for _, prefix := range []string{`"code":429,`, `"Code":201,`, `"unknown":false,`} {
		dir, r := evictionSetup(t)
		b, _ := json.Marshal(r)
		verifyHeld(t, dir, append([]byte("{"+prefix), b[1:]...))
	}
	dir, r := evictionSetup(t)
	b, _ := json.Marshal(r)
	verifyHeld(t, dir, bytes.Replace(b, []byte(`"code":201,`), nil, 1))
}
