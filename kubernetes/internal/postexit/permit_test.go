package postexit

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func example() Permit {
	return Permit{Evidence: Evidence{Action: Action, NamespaceUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", ServiceUID: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
		SourceUID: "cccccccc-cccc-cccc-cccc-cccccccccccc", UID: "dddddddd-dddd-dddd-dddd-dddddddddddd",
		Name: "copy-111111111111", Tx: strings.Repeat("1", 64), ID: strings.Repeat("2", 64), Sandbox: strings.Repeat("3", 64), Digest: strings.Repeat("4", 64),
		StartedAt: 10e9, FinishedAt: 20e9, Status: "CONTAINER_EXITED/0", VerifiedLogs: true, RetryRefused: true, GateClosed: true, ServiceWithdrawn: true},
		Issued: 21, Expires: 111}
}

func TestPermit(t *testing.T) {
	p := example()
	buf, _ := json.Marshal(p)
	if got, err := Decode[Permit](append(buf, '\n')); err != nil || got != p || !got.Valid(21) || !got.Valid(110) || got.Valid(20) || got.Valid(111) {
		t.Fatal("incorrect validity window")
	}
	for i, change := range []func(*Permit){
		func(q *Permit) { q.Evidence.Action = "retry" },
		func(q *Permit) { q.Evidence.Name = "other" },
		func(q *Permit) { q.Evidence.Tx = "short" },
		func(q *Permit) { q.Evidence.UID = q.Evidence.SourceUID },
		func(q *Permit) { q.Evidence.Sandbox = q.Evidence.ID },
		func(q *Permit) { q.Evidence.GateClosed = false },
		func(q *Permit) { q.Evidence.ServiceWithdrawn = false },
		func(q *Permit) { q.Evidence.VerifiedLogs = false },
		func(q *Permit) { q.Evidence.RetryRefused = false },
		func(q *Permit) { q.Evidence.Status = "CONTAINER_RUNNING" },
		func(q *Permit) { q.Evidence.FinishedAt = q.Evidence.StartedAt },
		func(q *Permit) { q.Evidence.FinishedAt = 25e9 },
		func(q *Permit) { q.Expires++ },
		func(q *Permit) { q.Issued = 112; q.Expires = 202 },
	} {
		q := p
		change(&q)
		if q.Valid(q.Issued) {
			t.Fatal("bad permit", i)
		}
	}
	for _, bad := range [][]byte{
		append(buf, '1'), []byte("{}"), []byte("null"), bytes.Repeat([]byte(" "), 4097),
		bytes.Replace(buf, []byte(`"issued":21`), []byte(`"issued":21,"issued":21`), 1),
		buf[:7],
		bytes.Replace(buf, []byte("issued"), []byte("Issued"), 1),
	} {
		if _, err := Decode[Permit](bad); err == nil {
			t.Fatal("noncanonical permit")
		}
	}
}
