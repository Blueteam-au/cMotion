package main

import (
	"errors"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

func (s spec) cgroup(id string) (ocistatus.CgroupPath, error) {
	linux, _ := s.raw["linux"].(object)
	value, _ := linux["cgroupsPath"].(string)
	leaf, ok := ocistatus.Lookup(s.uid, id, value)
	if !ok {
		return leaf, errors.New("unexpected cgroup path")
	}
	return leaf, nil
}

// go-runc emits the optional systemd flag after the JSON log format.
// Preserve it when rewriting create/start and require the bundle to
// agree. Unknown flag layouts must never reach a cold create.
func shimOperation(args []string) (int, error) {
	if len(args) < 8 || args[0] != "--root" || args[1] != root || args[2] != "--log" || args[3] == "" ||
		args[4] != "--log-format" || args[5] != "json" {
		return 0, errors.New("unsupported shim invocation")
	}
	n := 6
	if args[n] == "--systemd-cgroup" {
		n++
	}
	if len(args) < n+2 || strings.HasPrefix(args[n], "-") {
		return 0, errors.New("unsupported shim cgroup arguments")
	}
	return n, nil
}
