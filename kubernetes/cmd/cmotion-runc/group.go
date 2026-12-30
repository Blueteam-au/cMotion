package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

// A node-private group is one indivisible admission decision. Workload
// annotations never choose paths. The single-container layout stays intact.
type reservation struct {
	Layout  string   `json:"layout"`
	Tickets []ticket `json:"tickets"`
	slot    string
}

func (s spec) reservation(raw []byte) (*reservation, error) {
	var g reservation
	if err := json.Unmarshal(raw, &g); err != nil || len(g.Tickets) != 2 ||
		g.Layout != "regular" && g.Layout != "sidecar" {
		return nil, errors.New("invalid Pod reservation")
	}
	for i, t := range g.Tickets {
		p := t.Target
		if p.UID != s.uid || p.Pod != s.name || p.Container != []string{"memcached", "redis"}[i] ||
			t.Layout != "" || t.DirtyPages || p.CSI || p.LocalPV != "" || t.SessionIP != "" || t.Transfer != "" || t.Tree != (tasktree.Receipt{}) || !ocistatus.Pinned(p.Image) ||
			!idPattern.MatchString(p.Digest) || t.validate(p) != nil || t.SourceUID != g.Tickets[0].SourceUID {
			return nil, errors.New("incorrect member in Pod reservation")
		}
		if s.annotations[cri+"container-name"] == p.Container {
			g.slot = []string{"first", "second"}[i]
		}
	}
	if g.slot == "" {
		return nil, errors.New("unreserved Pod member")
	}
	return &g, nil
}

func (s spec) ticket() (ticket, error) {
	if s.group != nil {
		if s.group.slot == "first" {
			return s.group.Tickets[0], nil
		}
		return s.group.Tickets[1], nil
	}
	var t ticket
	raw, err := os.ReadFile(filepath.Join(s.dir(), "ticket.json"))
	if err == nil {
		err = json.Unmarshal(raw, &t)
	}
	return t, err
}

func verifySeal(d string) error { return verifyCheckpoint(d, false) }

func verifyCheckpoint(d string, tracked bool) error {
	seal, err := os.ReadFile(filepath.Join(d, "digest"))
	if err != nil {
		return err
	}
	sum, err := checkpointDigest(filepath.Join(d, "images"), tracked)
	if err != nil || sum != strings.TrimSpace(string(seal)) {
		return errors.New("checkpoint digest mismatch")
	}
	return nil
}

// On the tested kubelet, create/start for the first container precedes
// create for the second. Never wait for the second create inside the first.
// Require the other complete image before allowing the first restore.
func (g reservation) ready(dir, sandbox string) error {
	identity := filepath.Join(dir, "first", "claimed", "sandbox")
	if !idPattern.MatchString(sandbox) {
		return errors.New("missing group sandbox")
	}
	if g.slot == "first" {
		if err := verifySeal(filepath.Join(dir, "second")); err != nil {
			return err
		}
		return os.WriteFile(identity, []byte(sandbox), 0600)
	}
	prev, err := os.ReadFile(identity)
	if err != nil || string(prev) != sandbox {
		return errors.New("group sandbox changed")
	}
	if info, err := os.Stat(filepath.Join(dir, "first", "started")); err != nil || !info.IsDir() {
		return errors.New("second container before the first start")
	}
	return nil
}
