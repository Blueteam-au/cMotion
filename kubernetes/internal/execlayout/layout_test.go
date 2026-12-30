package execlayout

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

var idPattern = regexp.MustCompile("^[0-9a-f]{64}$")

func statFixture(values map[int]string) string {
	fields := make([]string, 52)
	for i := range fields {
		fields[i] = strconv.Itoa((i + 1) * 4096)
	}
	fields[0], fields[1], fields[2] = "822", "(thread) with\n) spaces)", "S"
	fields[49] = fields[48] // env_start may equal arg_end
	for key, value := range values {
		fields[key-1] = value
	}
	return strings.Join(fields, " ") + "\n"
}

func TestLayoutFingerprint(t *testing.T) {
	key, err := layoutFingerprint(822, statFixture(nil))
	if err != nil || !idPattern.MatchString(key) {
		t.Fatal("missing fingerprint", err)
	}
	for _, field := range []int{26, 27, 28, 45, 46, 47, 48, 49, 50, 51} {
		value := field*4096 + 1
		if field == 49 {
			value -= 2
		}
		got, err := layoutFingerprint(822, statFixture(map[int]string{field: strconv.Itoa(value)}))
		if err != nil || got == key {
			t.Fatal("ignored field", field, err)
		}
		if _, err := layoutFingerprint(822, statFixture(map[int]string{field: "0"})); err == nil {
			t.Fatal("accepted protected or unavailable field", field)
		}
	}
	// PID, comm, flags, ticks, host start time and current resident
	// memory can change independently of the restored execution image.
	moved, err := layoutFingerprint(21, statFixture(map[int]string{1: "21", 2: "(renamed)", 3: "T", 4: "12", 9: "1", 14: "2", 22: "3", 24: "4", 52: "5"}))
	if err != nil || moved != key {
		t.Fatal("unexpected host dependency", err)
	}
	for _, bad := range []string{"", "822 (missing)", statFixture(map[int]string{1: "823"}),
		statFixture(map[int]string{27: "x"}), statFixture(map[int]string{28: "-123"}),
		statFixture(map[int]string{48: "555555"}), statFixture(map[int]string{26: "1"}),
		statFixture(map[int]string{50: "123"}), statFixture(map[int]string{51: "18446744073709551616"})} {
		if _, err := layoutFingerprint(822, bad); err == nil {
			t.Fatal("invalid stat accepted")
		}
	}
}

func TestLayoutPolicyAndStoppedTask(t *testing.T) {
	temp := t.TempDir()
	pid := 822
	dir := filepath.Join(temp, strconv.Itoa(pid))
	sys := filepath.Join(temp, "sys", "kernel")
	for _, d := range []string{dir, sys} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	put := func(path, data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	policy := filepath.Join(sys, "randomize_va_space")
	persona := filepath.Join(dir, "personality")
	put(policy, "2\n")
	put(persona, "00000000\n")
	put(filepath.Join(dir, "cgroup"), "0::/expected\n")
	put(filepath.Join(dir, "stat"), statFixture(nil))
	if key, err := readLayout(temp, pid, "/expected"); err != nil || !idPattern.MatchString(key) {
		t.Fatal(err)
	}
	if _, err := readLayout(temp, pid, "/other"); err == nil {
		t.Fatal("changed cgroup")
	}
	for _, mode := range []string{"00040000", "ffffffff", "unknown", ""} {
		put(persona, mode)
		if _, err := readLayout(temp, pid, "/expected"); err == nil {
			t.Fatal("unchecked process policy")
		}
	}
	put(persona, "00000000\n")
	for _, mode := range []string{"1", "0", "3", ""} {
		put(policy, mode)
		if _, err := readLayout(temp, pid, "/expected"); err == nil {
			t.Fatal("disabled or partial randomization")
		}
	}
}
