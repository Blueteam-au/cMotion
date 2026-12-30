// Package execlayout compares Linux memory layout metadata without reading application data.
package execlayout

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var errLayout = errors.New("unavailable or changed process layout")

// Use only CRIU-restored mm fields in /proc/PID/stat. The command can
// contain spaces, newlines and parentheses. Neither addresses, argv,
// environment bytes nor process memory belong in a receipt or error.
// This is a private, supplementary cold-start check. Matching layouts
// do not prove application state or uniquely identify an execution.
func layoutFingerprint(pid int, stat string) (string, error) {
	end := strings.LastIndex(stat, ") ")
	if pid < 2 || end < 0 || !strings.HasPrefix(stat, strconv.Itoa(pid)+" (") {
		return "", errLayout
	}
	fields := strings.Fields(stat[end+2:]) // starts at stat field 3
	if len(fields) < 50 {
		return "", errLayout
	}
	var values [10]uint64
	for i, n := range [...]int{26, 27, 28, 45, 46, 47, 48, 49, 50, 51} {
		field := fields[n-3]
		value, err := strconv.ParseUint(field, 10, 64)
		if err != nil || value < 4096 || strconv.FormatUint(value, 10) != field {
			return "", errLayout
		}
		values[i] = value
	}
	// Code, data, argv and environment ranges must be ordered. Empty
	// environment is permitted. A hidden field can appear as zero or one.
	if values[0] >= values[1] || values[3] > values[4] || values[6] >= values[7] ||
		values[7] > values[8] || values[8] > values[9] {
		return "", errLayout
	}
	h := sha256.New()
	h.Write([]byte("cmotion/linux/mm/v1\x00"))
	if err := binary.Write(h, binary.BigEndian, values); err != nil {
		return "", errLayout
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Read accepts a host PID and an independently reconstructed exact
// cgroup v2 path. Neither is supplied by the application.
func Read(pid int, group string) (string, error) {
	return readLayout("/proc", pid, group)
}

func readLayout(proc string, pid int, group string) (string, error) {
	policy, err := os.ReadFile(filepath.Join(proc, "sys/kernel/randomize_va_space"))
	if err != nil || strings.TrimSpace(string(policy)) != "2" || pid < 2 || group == "" {
		return "", errLayout
	}
	// Hold this proc directory across the check, never follow a reused PID.
	task, err := os.OpenRoot(filepath.Join(proc, strconv.Itoa(pid)))
	if err != nil {
		return "", errLayout
	}
	defer task.Close()
	cgroup, err := task.ReadFile("cgroup")
	if err != nil || strings.TrimSpace(string(cgroup)) != "0::"+group {
		return "", errLayout
	}
	mode, err := task.ReadFile("personality")
	if err != nil {
		return "", errLayout
	}
	persona, err := strconv.ParseUint(strings.TrimSpace(string(mode)), 16, 32)
	const addrNoRandomize = 0x0040000
	if err != nil || persona&addrNoRandomize != 0 {
		return "", errLayout
	}
	stat, err := task.ReadFile("stat")
	if err != nil {
		return "", errLayout
	}
	return layoutFingerprint(pid, string(stat))
}
