package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/restoregate"
)

func choiceFixture(t *testing.T) (string, release, restoregate.Claim) {
	t.Helper()
	base, r, config := releaseFixture(t)
	dir := filepath.Join(base, r.UID)
	config.GuardTx, config.Transfer, config.Layout = r.Tx, "", strings.Repeat("e", 64)
	config.Target.Pod = "copy-" + r.Tx[:12]
	input, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"ticket.json": string(input), "claimed/layout": config.Layout, "digest": r.Digest} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	s := spec{uid: dstUID, sandbox: strings.Repeat("1", 64)}
	c := s.guard(r.ID, config)
	if err := recordClaim(dir, c); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(base, "staging", r.Tx, "final"), filepath.Join(dir, "images")); err != nil {
		t.Fatal(err)
	}
	return base, r, c
}

func TestRestoreChoiceRace(t *testing.T) {
	base, r, c := choiceFixture(t)
	dir := filepath.Join(base, r.UID)
	if err := checkChoice(dir, c); !os.IsNotExist(err) {
		t.Fatal("digest alone passed", err)
	}
	var wg sync.WaitGroup
	results := make(chan restoregate.Decision, 16)
	for i := range cap(results) {
		wg.Go(func() {
			d, err := r.choose(base, []string{restoregate.Grant, restoregate.Withdraw}[i%2])
			if err != nil {
				t.Error(err)
			}
			results <- d
		})
	}
	wg.Wait()
	close(results)
	first := <-results
	if !first.Matches(c, r.Digest) {
		t.Fatal("invalid choice")
	}
	for d := range results {
		if d != first {
			t.Fatal("conflicting decisions")
		}
	}
	if (checkChoice(dir, c) == nil) != (first.Action == restoregate.Grant) {
		t.Fatal("wrong runtime choice")
	}
}

func TestWithdrawalSurvivesDelayedGrant(t *testing.T) {
	for _, action := range []string{restoregate.Withdraw, restoregate.Grant} {
		base, r, c := choiceFixture(t)
		dir := filepath.Join(base, r.UID)
		first, err := r.choose(base, action)
		if err != nil || first.Action != action {
			t.Fatal(err)
		}
		for _, later := range []string{restoregate.Withdraw, restoregate.Grant} {
			if d, err := r.choose(base, later); err != nil || d != first {
				t.Fatal("choice changed", err)
			}
		}
		if (checkChoice(dir, c) == nil) != (action == restoregate.Grant) {
			t.Fatal("wrong runtime decision")
		}
		copy := c
		copy.Tx = ""
		if checkChoice(dir, copy) == nil {
			t.Fatal("missing transaction")
		}
		for _, field := range []string{"id", "sandbox", "layout", "tx", "uid"} {
			other := c
			switch field {
			case "id":
				other.ID = other.Tx
			case "sandbox":
				other.Sandbox = other.Tx
			case "layout":
				other.Layout = other.Tx
			case "tx":
				other.Tx = other.Layout
			case "uid":
				other.UID = srcUID
			}
			if checkChoice(dir, other) == nil {
				t.Fatal("changed " + field)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "choice.json"), []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := r.choose(base, restoregate.Withdraw); err == nil || checkChoice(dir, c) == nil {
			t.Fatal("damaged decision")
		}
	}
}

func TestUnsealedGrant(t *testing.T) {
	base, r, c := choiceFixture(t)
	dir := filepath.Join(base, r.UID)
	if err := os.Remove(filepath.Join(dir, "digest")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.choose(base, restoregate.Grant); err == nil {
		t.Fatal("grant without seal")
	}
	if _, err := r.choose(base, "unknown"); err == nil {
		t.Fatal("unknown choice")
	}
	changed := r
	changed.ID = changed.Digest
	if _, err := changed.choose(base, restoregate.Withdraw); err == nil {
		t.Fatal("unrelated ID")
	}
	v, err := r.choose(base, restoregate.Withdraw)
	if err != nil || v.Action != restoregate.Withdraw || checkChoice(dir, c) == nil {
		t.Fatal("withdrawal failed", err)
	}
}

func TestInspectChoiceNeverReleasesAReservation(t *testing.T) {
	for _, outcome := range []string{restoregate.Grant, restoregate.Withdraw} {
		base, r, c := choiceFixture(t)
		dir := filepath.Join(base, r.UID)
		for range 2 {
			obs, err := r.inspectChoice(base)
			if err != nil || !obs.Pending(c, r.Digest) || !absent(filepath.Join(dir, "choice.json")) {
				t.Fatalf("inspection changed the waiting reservation: %#v, %v", obs, err)
			}
			if err := checkChoice(dir, c); !os.IsNotExist(err) {
				t.Fatal("inspection bypassed the worker choice", err)
			}
		}
		decision, err := r.choose(base, outcome)
		if err != nil {
			t.Fatal(err)
		}
		obs, err := r.inspectChoice(base)
		if err != nil || obs.Pending(c, r.Digest) || obs.Winner != decision.Action || obs.Digest != decision.Digest || obs.Claim != c {
			t.Fatal("wrong decision readback", obs, err)
		}
	}
}

func TestInspectChoiceRefusesAmbiguousReservation(t *testing.T) {
	for _, entry := range []string{"started", "cancel", "claimed/id", "claimed/layout", "claimed/guard.json", "ticket.json", "digest", "images", "choice.json"} {
		t.Run(entry, func(t *testing.T) {
			base, r, _ := choiceFixture(t)
			dir := filepath.Join(base, r.UID)
			if entry == "images" {
				if err := os.Rename(filepath.Join(dir, entry), filepath.Join(dir, "stale")); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(filepath.Join(dir, entry), []byte("{}"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := r.inspectChoice(base); err == nil {
				t.Fatal("accepted unverified worker state")
			}
			if entry != "choice.json" && !absent(filepath.Join(dir, "choice.json")) {
				t.Fatal("installed a permit")
			}
		})
	}
}
