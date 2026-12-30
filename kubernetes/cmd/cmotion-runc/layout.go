package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/execlayout"
)

var errLayout = errors.New("stopped process differs from reserved layout")

type stoppedLayout struct {
	SourceUID string `json:"sourceUID"`
	UID       string `json:"uid"`
	ID        string `json:"id"`
	Digest    string `json:"digest"`
}

// The ticket may be read in two different shim invocations. A change
// between create and start must never turn off this check.
func checkClaimedLayout(d string, t ticket) error {
	prior, err := os.ReadFile(filepath.Join(d, "claimed", "layout"))
	if t.Layout == "" && os.IsNotExist(err) {
		return nil
	}
	if err != nil || !idPattern.MatchString(t.Layout) || string(prior) != t.Layout {
		return errLayout
	}
	return nil
}

func (s spec) confirmLayout(t ticket, id string, pid int) error {
	if err := checkClaimedLayout(s.dir(), t); err != nil {
		return err
	}
	if t.Layout == "" {
		return nil
	}
	group, err := s.cgroup(id)
	if err != nil {
		return errLayout
	}
	got, err := execlayout.Read(pid, group.Kernel)
	if err != nil || got != t.Layout {
		return errLayout
	}
	data, err := json.Marshal(stoppedLayout{t.SourceUID, s.uid, id, got})
	if err != nil {
		return errLayout
	}
	return os.WriteFile(filepath.Join(s.dir(), "claimed", "stopped.json"), data, 0600)
}
