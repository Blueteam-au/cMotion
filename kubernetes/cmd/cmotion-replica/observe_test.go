package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

func replicaPair(t *testing.T, tree bool) (volume, volume, []byte) {
	t.Helper()
	src, dst := fixture(t, !tree), fixture(t, false)
	if tree {
		src, _ = makeTree(t)
	}
	var ack []byte
	for _, label := range []string{"initial", "delta", "final"} {
		if tree {
			frame := runTree(t, src, "send", label, ack)
			ack = runTree(t, dst, "receive", label, frame)
		} else {
			var frame, output bytes.Buffer
			check(t, src.run("send", tx, label, bytes.NewReader(ack), &frame))
			check(t, dst.run("receive", tx, label, &frame, &output))
			ack = output.Bytes()
		}
	}
	return src, dst, ack
}

func observe(t *testing.T, v volume, op string, q request) localproof.Observation {
	t.Helper()
	var out bytes.Buffer
	check(t, v.run(op, tx, "final", bytes.NewReader(encode(t, q)), &out))
	var result localproof.Observation
	check(t, json.Unmarshal(out.Bytes(), &result))
	if strings.Contains(out.String(), v.dir) || strings.Contains(out.String(), "mnt:") {
		t.Fatal("disclosed host layout")
	}
	return result
}

func inspectBoth(t *testing.T, src, dst volume, prefix string, ack []byte) localproof.Pair {
	t.Helper()
	q := request{Receipt: ack}
	return localproof.Pair{Source: observe(t, src, prefix+"inspect-source", q), Target: observe(t, dst, prefix+"inspect-target", q)}
}

func retirePair(t *testing.T, src, dst volume, prefix string, ack []byte) localproof.Pair {
	t.Helper()
	guard := inspectBoth(t, src, dst, prefix, ack)
	result := observe(t, src, prefix+"retire", request{Receipt: ack, Expected: &guard})
	guard.Source = result
	return guard
}

func TestGuardedRecoveryAfterBothRenames(t *testing.T) {
	for _, prefix := range []string{"", "tree-"} {
		t.Run(prefix+"handoff", func(t *testing.T) {
			src, dst, ack := replicaPair(t, prefix != "")
			q := request{Receipt: ack}
			before := inspectBoth(t, src, dst, prefix, ack)
			if !before.Initial(localproof.Digest(ack)) {
				t.Fatal("unexpected original layout")
			}
			for _, step := range []struct {
				worker    volume
				op, probe string
				initial   localproof.Observation
				after     string
			}{
				{src, "retire", "inspect-source", before.Source, "retired"},
				{dst, "publish", "inspect-target", before.Target, "active"},
			} {
				pair := before
				if step.op == "publish" {
					pair = pair.At("retired", "final")
				}
				guard := request{Receipt: ack, Expected: &pair}
				want := step.initial
				want.Location = step.after
				first := observe(t, step.worker, prefix+step.op, guard)
				fresh := observe(t, step.worker, prefix+step.probe, q)
				retry := observe(t, step.worker, prefix+step.op, guard)
				if first != want || fresh != want || retry != want {
					t.Fatal("changed identity after lost acknowledgement")
				}
				if step.worker.run(prefix+step.op, tx, "final", bytes.NewReader(encode(t, q)), io.Discard) == nil {
					t.Fatal("missing guard")
				}
				changed := pair
				if step.op == "publish" {
					changed.Target.Identity = tx
				} else {
					changed.Source.Identity = tx
				}
				guard.Expected = &changed
				if step.worker.run(prefix+step.op, tx, "final", bytes.NewReader(encode(t, guard)), io.Discard) == nil {
					t.Fatal("foreign identity")
				}
			}
			// The same tree with an extra live alias can never be confirmed.
			check(t, os.Symlink("active", filepath.Join(dst.dir, tx+"-"+prefix+"final")))
			if dst.run(prefix+"inspect-target", tx, "final", bytes.NewReader(encode(t, q)), io.Discard) == nil {
				t.Fatal("stale alias")
			}
		})
	}
}

func TestGuardedPublicationRejectsReplacementAndContentDrift(t *testing.T) {
	for _, mode := range []string{"copy", "corrupt", "absent", "overlap", "receipt", "phase", "target", "unretired", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			src, dst, ack := replicaPair(t, false)
			q := request{Receipt: ack}
			proof := retirePair(t, src, dst, "", ack)
			q.Expected = &proof
			staging := filepath.Join(dst.dir, tx+"-final")
			active := filepath.Join(dst.dir, "active")
			round, transactionID := "final", tx
			switch mode {
			case "copy":
				tree, data, err := dst.read(staging)
				check(t, err)
				check(t, os.Rename(staging, staging+"-moved"))
				check(t, dst.install(staging, tree, data))
			case "corrupt":
				check(t, os.WriteFile(filepath.Join(staging, "appendonlydir", names[1]), []byte("untracked"), 0600))
			case "absent":
				check(t, os.Rename(staging, staging+"-missing"))
			case "overlap":
				check(t, os.Mkdir(active, 0700))
			case "receipt":
				proof.Target.Receipt = strings.Repeat("3", 64)
			case "phase":
				round = "initial"
			case "target":
				proof.Target.Location = "active"
			case "unretired":
				proof.Source.Location = "active"
			case "foreign":
				transactionID = strings.Repeat("4", 64)
			}
			if dst.run("publish", transactionID, round, bytes.NewReader(encode(t, q)), io.Discard) == nil {
				t.Fatal("published changed replica")
			}
			if mode != "overlap" {
				if _, err := os.Lstat(active); !os.IsNotExist(err) {
					t.Fatal("unexpected publication")
				}
			}
		})
	}
}

func TestRetiredReplicaStillNeedsFinalImage(t *testing.T) {
	for _, prefix := range []string{"", "tree-"} {
		src, dst, ack := replicaPair(t, prefix != "")
		q := request{Receipt: ack}
		guard := inspectBoth(t, src, dst, prefix, ack)
		q.Expected = &guard
		observe(t, src, prefix+"retire", q)
		root := filepath.Join(src.dir, tx+"-"+prefix+"retired")
		check(t, os.WriteFile(filepath.Join(root, "unexpected"), []byte("new"), 0600))
		if src.run(prefix+"retire", tx, "final", bytes.NewReader(encode(t, q)), io.Discard) == nil {
			t.Fatal("retired tree changed")
		}
		q.Expected = nil
		if src.run(prefix+"inspect-source", tx, "final", bytes.NewReader(encode(t, q)), io.Discard) == nil {
			t.Fatal("stale source")
		}
	}
}
