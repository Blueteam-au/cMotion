package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	n "github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

const database = "/data/receipts.db"
const schema = "CREATE TABLE receipts(seq INTEGER PRIMARY KEY, digest TEXT NOT NULL)"

// This fixture closes the SQLite connection after each durable transaction.
// The supervisor serializes requests with checkpoint operations. No WAL or
// open SQLite lock crosses the restore boundary.
func sqlite(path, query string, readOnly bool) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	args := []string{"-batch", "-bail", "-init", "/dev/null", "-cmd", ".timeout 3000"}
	if readOnly {
		args = append(args, "-readonly")
	}
	cmd := exec.CommandContext(ctx, "/usr/bin/sqlite3", append(args, path, query)...)
	cmd.Env = []string{"HOME=/tmp"}
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("SQLite transaction or integrity check: %w", err)
	}
	return out, nil
}
func insert(w n.Witness) error {
	// Both fields are internally generated. No client input reaches SQL.
	_, err := sqlite(database, fmt.Sprintf("INSERT INTO receipts VALUES(%d,'%s')", w.Count, w.Digest), false)
	return err
}
func checkDB(path string, ledger []byte, exact bool) error {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() <= 0 || st.Size() > maxDisk {
		return errors.New("invalid lab database")
	}
	out, err := sqlite(path, "PRAGMA integrity_check; SELECT sql FROM sqlite_schema; SELECT digest FROM receipts ORDER BY seq;", true)
	if err != nil {
		return err
	}
	header := []byte("ok\n" + schema + "\n")
	if !bytes.HasPrefix(out, header) {
		return errors.New("SQLite integrity or schema mismatch")
	}
	rows := out[len(header):]
	if len(rows)%65 != 0 || !bytes.HasPrefix(ledger, rows) || exact && len(rows) != len(ledger) {
		return errors.New("SQLite contents differ from ledger")
	}
	seq, err := sqlite(path, "SELECT count(*),coalesce(min(seq),1),coalesce(max(seq),0) FROM receipts;", true)
	if err != nil || string(seq) != fmt.Sprintf("%d|1|%d\n", len(rows)/65, len(rows)/65) {
		return errors.New("SQLite sequence mismatch")
	}
	return nil
}

func snapshotDB(ledger []byte) ([]byte, error) {
	if err := checkDB(database, ledger, true); err != nil {
		return nil, err
	}
	return os.ReadFile(database)
}

// Replace only an inactive, proven prefix. A partial write cannot replace
// either the old file or the active source. Directory fsync precedes restore.
func installDB(path string, ledger, data []byte, expected string) error {
	if len(data) == 0 || len(data) > maxDisk || n.Hash(data) != expected {
		return errors.New("invalid SQLite snapshot digest")
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		if err = checkDB(path, ledger, false); err != nil {
			return err
		}
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".sqlite-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = checkDB(tmp.Name(), ledger, true); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	if err = parent.Sync(); err != nil {
		return err
	}
	got, err := os.ReadFile(path)
	if err != nil || n.Hash(got) != expected {
		return errors.New("SQLite readback failed")
	}
	return nil
}
