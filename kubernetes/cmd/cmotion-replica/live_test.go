package main

import (
	"bytes"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

// Encode a real test transaction independently from the prefix reader.
func recordAOF(w *bytes.Buffer, values ...string) {
	fmt.Fprintf(w, "*%d\r\n", len(values))
	for _, v := range values {
		fmt.Fprintf(w, "$%d\r\n%s\r\n", len(v), v)
	}
}

func TestLiveAOF(t *testing.T) {
	src, dst := fixture(t, true), fixture(t, false)
	dir := filepath.Join(src.dir, "active", "appendonlydir")
	check(t, os.WriteFile(filepath.Join(dir, names[0]), nil, 0640))
	var log bytes.Buffer
	var marks []localproof.AOFEnd
	chain := ""
	for i := 1; i <= 3; i++ {
		recordAOF(&log, "MULTI")
		if i == 1 {
			recordAOF(&log, "SELECT", "0")
		}
		recordAOF(&log, "incr", "count")
		chain = fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("%s:%d", chain, i))))
		recordAOF(&log, "set", "chain", chain)
		recordAOF(&log, "EXEC")
		w := localproof.AOFEnd{Count: int64(i), Chain: chain}
		if !w.Verify(log.Bytes()) || w.Verify(log.Bytes()[:log.Len()-1]) || log.Len() != 23+125*i {
			t.Fatal("wrong transaction boundary")
		}
		marks = append(marks, w)
	}
	path := filepath.Join(dir, names[1])
	check(t, os.WriteFile(path, log.Bytes(), 0640))
	var previous *receipt
	send := func(mark localproof.AOFEnd, round string, output *bytes.Buffer) error {
		raw, err := json.Marshal(map[string]any{"Previous": previous, "End": mark})
		check(t, err)
		return src.run("send-live", tx, round, bytes.NewReader(raw), output)
	}
	for i, round := range []string{"initial", "delta", "final"} {
		w := marks[i]
		var raw, ack bytes.Buffer
		bad := w
		bad.Chain = marks[(i+1)%3].Chain
		if send(bad, round, &raw) == nil || raw.Len() != 0 {
			t.Fatal("accepted changed chain")
		}
		if i == 2 {
			// A live prefix is never a complete frozen snapshot.
			check(t, os.WriteFile(path, append(log.Bytes(), '*'), 0640))
			if send(w, round, &raw) == nil {
				t.Fatal("partial final write")
			}
			check(t, os.WriteFile(path, log.Bytes(), 0640))
		}
		check(t, send(w, round, &raw))
		var corrupt frame
		check(t, json.Unmarshal(raw.Bytes(), &corrupt))
		corrupt.Current.End = bad
		altered, err := json.Marshal(corrupt)
		check(t, err)
		if dst.run("receive", tx, round, bytes.NewReader(altered), &ack) == nil {
			t.Fatal("receiver trusted wrong chain")
		}
		check(t, dst.run("receive", tx, round, &raw, &ack))
		check(t, json.Unmarshal(ack.Bytes(), &previous))
		if previous.End != w || previous.Tree.Files[1].Size != w.Size() || i > 0 && previous.Bytes != 125 {
			t.Fatal("sent data beyond acknowledged prefix")
		}
	}
}
