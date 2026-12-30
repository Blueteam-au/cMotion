package main

import (
	"errors"
	"strings"
)

// containerd passes a slice:prefix:id tuple to runc for systemd and an
// absolute cgroup path for cgroupfs. Only accept a fully reconstructed
// leaf for this exact Pod UID and container ID. Never join an arbitrary
// OCI value to /sys/fs/cgroup.
type cgroupPath struct {
	kernel, oci, qos string
	systemd          bool
}

func cgroupPaths(uid, id string) []cgroupPath {
	if !uidPattern.MatchString(uid) || !idPattern.MatchString(id) {
		return nil
	}
	paths := make([]cgroupPath, 0, 6)
	for _, qos := range []string{"Burstable", "BestEffort", "Guaranteed"} {
		component := strings.ToLower(qos)
		fs, dir, slice := "/kubepods/", "/kubepods.slice/", "kubepods"
		if qos != "Guaranteed" {
			fs += component + "/"
			slice += "-" + component
			dir += slice + ".slice/"
		}
		leaf := fs + "pod" + uid + "/" + id
		pod := slice + "-pod" + strings.ReplaceAll(uid, "-", "_") + ".slice"
		paths = append(paths,
			cgroupPath{kernel: leaf, oci: leaf, qos: qos},
			cgroupPath{kernel: dir + pod + "/cri-containerd-" + id + ".scope", oci: pod + ":cri-containerd:" + id, qos: qos, systemd: true})
	}
	return paths
}

func (s spec) cgroup(id string) (cgroupPath, error) {
	linux, _ := s.raw["linux"].(object)
	for _, path := range cgroupPaths(s.uid, id) {
		if linux["cgroupsPath"] == path.oci {
			return path, nil
		}
	}
	return cgroupPath{}, errors.New("unexpected cgroup path")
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
