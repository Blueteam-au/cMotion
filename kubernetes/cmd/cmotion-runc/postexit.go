//go:build cmotion_postexit

package main

import (
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/postexit"
)

// The private permit is installed only after the separately verified exit
// of the restored task. An error in restore never enters this branch.
func (s spec) postExit(op, id string, t ticket) (bool, error) {
	d := s.dir()
	path := filepath.Join(d, "post-exit.json")
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > 4096 {
		return false, postexit.ErrPermit
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return false, postexit.ErrPermit
	}
	p, err := postexit.Decode[postexit.Permit](data)
	if err != nil || !s.permitsExit(p, id, t, time.Now().Unix()) {
		return false, postexit.ErrPermit
	}
	old, err := observe(s.uid, p.Evidence.ID, "retired")
	if err != nil || !old.Gone || !p.Valid(time.Now().Unix()) {
		return false, postexit.ErrPermit
	}
	if err = claimEmptyStart(d, op, id, p.Evidence.ID); err != nil {
		return false, err
	}
	return true, nil
}

func (s spec) permitsExit(p postexit.Permit, id string, t ticket, now int64) bool {
	e := p.Evidence
	// t.validate has already checked the complete OCI fingerprint against
	// the original reservation. No alternate spec or partial ticket is valid.
	expected := ticket{SourceUID: e.SourceUID, Target: profile{Pod: e.Name, UID: e.UID, Container: "catalog", Image: postexit.Image, QoS: "Burstable", Digest: e.Digest}}
	_, criConfig := s.annotations["org.criu.config"]
	return p.Valid(now) && t == expected && s.kind == "container" && s.group == nil && s.uid == e.UID &&
		s.name == e.Name && s.sandbox == e.Sandbox && !criConfig && idPattern.MatchString(id) && id != e.ID && id != e.Sandbox
}

// A failed create or start consumes the corresponding claim. These files
// live under a trusted, node-private tmpfs. Loss of this directory also
// removes the underlying ticket, causing future attempts to be refused.
func claimEmptyStart(d, op, id, previous string) error {
	original, err := os.ReadFile(filepath.Join(d, "claimed", "id"))
	if err != nil || string(original) != previous {
		return postexit.ErrPermit
	}
	info, err := os.Lstat(filepath.Join(d, "started"))
	if err != nil || !info.IsDir() {
		return postexit.ErrPermit
	}
	for _, name := range []string{"cancel", "post-exit-started"} {
		if _, err = os.Lstat(filepath.Join(d, name)); !errors.Is(err, os.ErrNotExist) {
			return postexit.ErrPermit
		}
	}
	claim := filepath.Join(d, "post-exit-claimed")
	switch op {
	case "create":
		if err = os.Mkdir(claim, 0700); err != nil {
			return postexit.ErrPermit
		}
		return os.WriteFile(filepath.Join(claim, "id"), []byte(id), 0600)
	case "start":
		current, err := os.ReadFile(filepath.Join(claim, "id"))
		if err != nil || string(current) != id {
			return postexit.ErrPermit
		}
		return os.Mkdir(filepath.Join(d, "post-exit-started"), 0700)
	default:
		return postexit.ErrPermit
	}
}
