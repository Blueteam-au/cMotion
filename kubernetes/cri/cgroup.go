package main

import (
	"errors"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

func populated(tree fs.FS, path string) (bool, error) {
	data, err := fs.ReadFile(tree, path+"/cgroup.events")
	if errors.Is(err, fs.ErrNotExist) {
		if _, stat := fs.Stat(tree, path); errors.Is(stat, fs.ErrNotExist) {
			return false, nil
		}
	}
	if err != nil {
		return false, errScope
	}
	var seen, active bool
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "populated" {
			continue
		}
		if seen || len(fields) != 2 || fields[1] != "0" && fields[1] != "1" {
			return false, errScope
		}
		active, seen = fields[1] == "1", true
	}
	if !seen {
		return false, errScope
	}
	return active, nil
}

// Check each possible cgroup-v2 Pod parent. Its populated bit covers
// all descendants, including a different attempt or a sandbox process.
func (r request) checkGroups(tree fs.FS) error {
	paths := ocistatus.CgroupPaths(r.uid, r.id)
	if _, err := fs.Stat(tree, "cgroup.controllers"); err != nil || len(paths) == 0 {
		return errScope
	}
	live := 0
	for _, path := range paths {
		leaf := strings.TrimPrefix(path.Kernel, "/")
		parent, err := populated(tree, filepath.Dir(leaf))
		if err != nil {
			return errScope
		}
		child, err := populated(tree, leaf)
		// A waiting Pod has one populated sandbox parent but no
		// processes in the claimed application leaf. This observation
		// alone cannot rule out a later start.
		if err != nil || r.state == "waiting" && child || r.state != "waiting" && child != parent {
			return errScope
		}
		if parent {
			live++
		}
	}
	if (r.state == "active" || r.state == "waiting") && live == 1 || r.state == "retired" && live == 0 {
		return nil
	}
	return errScope
}
