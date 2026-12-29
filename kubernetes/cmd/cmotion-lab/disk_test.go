package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	n "github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

func TestVerifiedAppendOnly(t *testing.T) {
	p := filepath.Join(t.TempDir(), "ledger")
	first := n.Hash([]byte(n.Hash(nil) + "/1"))
	second := n.Hash([]byte(first + "/2"))
	a := []byte(first + "\n")
	b := []byte(first + "\n" + second + "\n")
	w := n.Witness{Persistent: true, ID: n.Nonce(), Count: 2, Digest: second, FD: 4, Offset: 130}
	d, err := delta(a, stamp(nil), n.Witness{})
	if err != nil {
		t.Fatal(err)
	}
	if err = appendDelta(p, d); err != nil {
		t.Fatal(err)
	}
	if err = appendDelta(p, d); err == nil {
		t.Fatal("duplicate append accepted")
	}
	if _, err = delta(a, stamp(b), w); err == nil {
		t.Fatal("rewind accepted")
	}
	if _, err = delta(b, stamp(bytes.Repeat([]byte{'x'}, 65)), w); err == nil {
		t.Fatal("divergent prefix accepted")
	}
	d, err = delta(b, stamp(a), w)
	if err != nil || len(d.Data) != 65 {
		t.Fatal(err)
	}
	d.Data[0] ^= 1
	if err = appendDelta(p, d); err == nil {
		t.Fatal("corrupt transfer accepted")
	}
	if _, err = delta(b, stamp(a), w); err == nil {
		t.Fatal("corrupt chain accepted")
	}
	d.Data[0] ^= 1
	if err = appendDelta(p, d); err != nil {
		t.Fatal(err)
	}
	got, err := contents(p)
	if err != nil || !bytes.Equal(got, b) {
		t.Fatal("wrong data", err)
	}
	if err = os.WriteFile(p, []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = contents(p); err == nil {
		t.Fatal("torn record accepted")
	}
}
func TestGatewayRejectsStaleCommands(t *testing.T) {
	s := server{gateway: true, uid: "gate", route: n.Route{UID: "owner"}, ready: true}
	for _, m := range []n.Message{
		{Op: "hold", UID: "replacement", Tx: "x", Route: s.route},
		{Op: "hold", UID: "gate", Tx: "x", Route: n.Route{UID: "wrong"}},
		{Op: "hold", UID: "gate", Route: s.route},
	} {
		if _, err := s.handle(m); err == nil || !s.ready {
			t.Fatal("stale hold accepted")
		}
	}
	if _, err := s.handle(n.Message{Op: "hold", UID: "gate", Tx: "x", Route: s.route}); err != nil || s.ready {
		t.Fatal(err)
	}
	for _, op := range []string{"hold", "activate"} {
		if _, err := s.handle(n.Message{Op: op, UID: "gate", Tx: "other", Route: s.route}); err == nil || s.ready {
			t.Fatal("competing transaction accepted")
		}
	}
}

func TestSQLiteReplica(t *testing.T) {
	if _, err := os.Stat("/usr/bin/sqlite3"); err != nil {
		t.Skip("requires sqlite3 CLI")
	}
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "source.db"), filepath.Join(dir, "target.db")
	d := n.Hash([]byte(n.Hash(nil) + "/1"))
	ledger := []byte(d + "\n")
	if _, err := sqlite(src, schema+";INSERT INTO receipts VALUES(1,'"+d+"');", false); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err = installDB(dst, ledger, b, n.Hash(b)); err != nil {
		t.Fatal(err)
	}
	if err = checkDB(dst, ledger, true); err != nil {
		t.Fatal(err)
	}
	if err = installDB(dst, ledger, b, n.Hash(nil)); err == nil {
		t.Fatal("bad database digest accepted")
	}
	if _, err = sqlite(dst, "UPDATE receipts SET digest=lower(hex(zeroblob(32)));", false); err != nil {
		t.Fatal(err)
	}
	if err = installDB(dst, ledger, b, n.Hash(b)); err == nil {
		t.Fatal("divergent database overwritten")
	}
}
