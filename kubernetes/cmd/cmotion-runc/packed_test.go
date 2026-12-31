//go:build cmotion_pair

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestBulkAndPackedLeg(t *testing.T) {
	src, dst := preDumpFixture(t)
	for index, op := range []string{"bulk", "tracked-pages", "packed"} {
		var frame, ack bytes.Buffer
		if err := layer(src, "cmotion-send-"+op, rounds[index], nil, &frame); err != nil {
			t.Fatal(err)
		}
		data := frame.Bytes()
		altered := bytes.Clone(data)
		// Keep the failure deterministic. A random bit in compressed JSON
		// can change whitespace or ignored optional fields only.
		if op == "tracked-pages" {
			clear(altered[:4])
		} else {
			altered[len(data)-1] ^= 1
		}
		for _, bad := range [][]byte{data[:len(data)-1], append(bytes.Clone(data), 0), altered} {
			if err := layer(dst, "cmotion-receive-"+op, rounds[index], bytes.NewReader(bad), &ack); err == nil || ack.Len() != 0 || !absent(filepath.Join(dst, rounds[index])) {
				t.Fatal("published corrupted transfer", op)
			}
		}
		if err := layer(dst, "cmotion-receive-"+op, rounds[index], &frame, &ack); err != nil {
			t.Fatal(err)
		}
		var r trackedReceipt
		if err := json.Unmarshal(ack.Bytes(), &r); err != nil || r.Packed != (index == 2) || r.PageBytes != int64(os.Getpagesize()) {
			t.Fatal("incorrect receipt", err)
		}
		want, err := trackedSeal(filepath.Join(src, rounds[index]), index, true, true)
		if err != nil || r.Digest != want.Digest || r.Parent != want.Parent {
			t.Fatal("altered receipt", err)
		}
	}
	for _, op := range []string{"cmotion-send-verity", "cmotion-send-bulk"} {
		if layer(src, op, "final", nil, io.Discard) == nil {
			t.Fatal("invalid bulk operation")
		}
	}
}

func TestPrimedSenderWaitsForExactTransaction(t *testing.T) {
	src, dst := preDumpFixture(t)
	tx := filepath.Base(src)
	var frame, ack bytes.Buffer
	for _, name := range []string{"initial", "delta"} {
		if err := layer(src, "cmotion-send-tracked-pages", name, nil, &frame); err != nil {
			t.Fatal(err)
		}
		if err := layer(dst, "cmotion-receive-tracked-pages", name, &frame, io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	for _, bad := range []string{"", tx, tx + "\n ", tx[1:] + "!\n"} {
		if layer(src, "cmotion-send-primed", "final", bytes.NewBufferString(bad), &frame) == nil || frame.String() != "+\n" {
			t.Fatal("premature transfer")
		}
		frame.Reset()
	}
	if err := layer(src, "cmotion-send-primed", "final", bytes.NewBufferString(tx+"\n"), &frame); err != nil {
		t.Fatal(err)
	}
	if string(frame.Next(2)) != "+\n" {
		t.Fatal("no confirmation")
	}
	if err := layer(dst, "cmotion-receive-packed", "final", bytes.NewReader(frame.Bytes()), io.Discard); err == nil {
		t.Fatal("unannounced priming")
	}
	if err := layer(dst, "cmotion-receive-primed", "final", &frame, &ack); err != nil {
		t.Fatal(err)
	}
	var proof trackedReceipt
	if json.Unmarshal(ack.Bytes(), &proof) != nil || !proof.Primed || !proof.Packed {
		t.Fatal("missing receipt")
	}
}

func TestPrimedSenderJoinsBothChecksBeforeSending(t *testing.T) {
	for _, name := range []string{"initial/parent", "final/pstree.img"} {
		t.Run(name, func(t *testing.T) {
			src, _ := preDumpFixture(t)
			path := filepath.Join(src, name)
			// A foreign parent fails ancestry validation. A non-regular
			// final image also fails the independently running capture.
			if filepath.Ext(name) == ".img" {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			var frame bytes.Buffer
			input := bytes.NewBufferString(filepath.Base(src) + "\n")
			if err := layer(src, "cmotion-send-primed", "final", input, &frame); err == nil || frame.String() != "+\n" {
				t.Fatalf("unverified frame returned %d bytes, err=%v", frame.Len(), err)
			}
		})
	}
}
