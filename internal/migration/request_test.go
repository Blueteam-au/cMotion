package migration

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A request may wait in the API while the same workload moves away and back.
func TestQueuedMoveRequiresOriginalGeneration(t *testing.T) {
	c := &controller{dir: t.TempDir()}
	owner := Owner{Node: "a", Generation: strings.Repeat("a", 32)}
	id := strings.Repeat("b", 32)
	request := moveRequest{owner.Node + "/" + owner.Generation, id}
	job := Job{ID: uid(), From: owner, To: Owner{Node: "b"}}
	if err := c.bindRequest(&job, request); err != nil {
		t.Fatal(err)
	}
	if job.ID != id || job.To.Generation != id || job.From != owner {
		t.Fatalf("request must identify the new generation and leave source intact: %+v", job)
	}
	for _, mismatch := range []Owner{
		{Node: "c", Generation: owner.Generation},
		{Node: "a", Generation: strings.Repeat("c", 32)},
	} {
		job.From = mismatch
		if err := c.bindRequest(&job, request); err == nil {
			t.Fatalf("accepted stale owner %+v", mismatch)
		}
	}
	job.From = owner
	if err := os.WriteFile(filepath.Join(c.dir, id+".json"), []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.bindRequest(&job, request); err == nil {
		t.Fatal("reused a transaction that already has a receipt")
	}
}

func TestRequestOptionsAreScoped(t *testing.T) {
	id := strings.Repeat("a", 32)
	from := "a/" + strings.Repeat("b", 32)
	for _, test := range []struct {
		op, owner, tx string
		ok            bool
	}{
		{"check", from, "", true}, {"move", from, id, true},
		{"move", from, "", true}, {"recover", "", "", true},
		{"move", "", id, false}, {"move", from, "../state", false},
		{"check", from, id, false}, {"stop", from, "", false},
		{"recover", from, id, false}, {"move", "b/123", "", false},
		{"move", "a/" + id, id, false},
	} {
		err := (moveRequest{test.owner, test.tx}).validate(test.op)
		if (err == nil) != test.ok {
			t.Errorf("%+v: %v", test, err)
		}
	}
}

func TestExplicitEmptyRequestOptionsNeverDisableGuards(t *testing.T) {
	for _, flag := range []string{"--if-owner", "--transaction-id"} {
		args := []string{"--config", filepath.Join(t.TempDir(), "absent"), flag + "=", "move", "demo", "b"}
		if err := Run(args, io.Discard); err == nil || !strings.Contains(err.Error(), flag) {
			t.Errorf("empty %s reached the controller: %v", flag, err)
		}
	}
}

func TestRetainedDecisionPreventsIDReuseAfterReceiptArchival(t *testing.T) {
	id := strings.Repeat("b", 32)
	c := &controller{dir: t.TempDir(), state: State{Last: &Job{ID: id, Phase: "rolled-back"}}}
	job := Job{From: Owner{Node: "a", Generation: strings.Repeat("a", 32)}}
	if err := c.bindRequest(&job, moveRequest{"a/" + job.From.Generation, id}); err == nil {
		t.Fatal("reused the ID of the last recorded decision")
	}
}

func TestOnlyGuardedRequestsReportBudgetRefusals(t *testing.T) {
	policy := Policy{Profile: "balanced", MaxPauseMS: 999, PreferredPauseMS: 500, OverheadMS: 950, DrainMS: 50}
	refusal := policy.validateBudget()
	if refusal == nil {
		t.Fatal("expected the measured overhead to exhaust the budget")
	}
	for _, owner := range []string{"", "a/" + strings.Repeat("a", 32)} {
		var out bytes.Buffer
		err := (moveRequest{owner: owner}).failure(&out, refusal)
		if err != refusal || (owner == "" && out.Len() != 0) ||
			(owner != "" && strings.TrimSpace(out.String()) != `{"reason":"PauseBudgetUnavailable"}`) {
			t.Fatalf("unexpected refusal for %q: %v %s", owner, err, out.String())
		}
	}
}

func TestGuardedCheckRejectsSameImpossibleBudgetAsMove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	cfg := `{
		"node":"a","controller":"a","hook":"/unused",
		"nodes":{"a":{"address":"10.0.0.1"},"b":{"address":"10.0.0.2","ssh":"b"}},
		"workloads":{"demo":{"image":"` + helperImage + `","port":8080,"memoryMiB":128,"healthPath":"/"}}
	}`
	if err := os.WriteFile(path, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	// The default reserves already use 450 ms. Decline before contacting a host.
	for _, op := range []string{"check", "move"} {
		var out bytes.Buffer
		args := []string{"--config", path, "--if-owner", "a/" + strings.Repeat("a", 32), "--max-pause-ms", "450", op, "demo", "b"}
		if err := Run(args, &out); err != errPauseBudget || strings.TrimSpace(out.String()) != `{"reason":"PauseBudgetUnavailable"}` {
			t.Errorf("%s: unexpected refusal %v %s", op, err, out.String())
		}
	}
}

func TestReceiptMustBelongToRequestedTransaction(t *testing.T) {
	c := &controller{dir: t.TempDir()}
	id := strings.Repeat("b", 32)
	path := filepath.Join(c.dir, id+".json")
	if _, err := c.receipt("../state"); err == nil {
		t.Fatal("accepted a path")
	}
	if job, err := c.receipt(id); err != nil || job != nil {
		t.Fatalf("unrecorded receipt: %v %v", job, err)
	}
	end := time.Now()
	job := Job{ID: id, Phase: "committed", Ended: &end}
	if err := save(path, job); err != nil {
		t.Fatal(err)
	}
	if got, err := c.receipt(id); err != nil || got == nil || got.ID != id {
		t.Fatalf("valid receipt: %v %v", got, err)
	}
	for _, bad := range []Job{{ID: uid(), Ended: &end}, {ID: id}} {
		if err := save(path, bad); err != nil {
			t.Fatal(err)
		}
		if _, err := c.receipt(id); err == nil {
			t.Fatal("accepted a mismatched or incomplete receipt")
		}
	}
}
