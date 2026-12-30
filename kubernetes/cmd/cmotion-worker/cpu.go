package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

var errCPU = errors.New("missing, heterogeneous or unsupported online CPU inventory")

// Inspect every logical CPU. A single cpuinfo stanza can miss asymmetric
// ISA features. Ignore changing clocks and unrelated identifiers.
func processors(src io.Reader, arch string) (int, string, error) {
	fields := []string{"Features", "CPU implementer", "CPU architecture", "CPU variant", "CPU part", "CPU revision"}
	if arch == "amd64" {
		fields = []string{"flags", "vendor_id", "cpu family", "model", "model name", "stepping"}
	} else if arch != "arm64" {
		return 0, "", errCPU
	}
	reader := &io.LimitedReader{R: src, N: (32 << 20) + 1}
	scan := bufio.NewScanner(reader)
	scan.Buffer(nil, 1<<20)
	count := 0
	common := ""
	stanza := map[string]string{}
	flush := func() bool {
		if len(stanza) == 0 {
			return true
		}
		if stanza["processor"] != strconv.Itoa(count) {
			return false
		}
		delete(stanza, "processor")
		for _, name := range fields {
			if stanza[name] == "" {
				return false
			}
		}
		flags := strings.Fields(stanza[fields[0]])
		slices.Sort(flags)
		if len(flags) == 0 || len(slices.Compact(flags)) != len(flags) {
			return false
		}
		stanza[fields[0]] = strings.Join(flags, " ")
		raw, _ := json.Marshal(stanza)
		value := workerstatus.Hash("cpu-"+arch, string(raw))
		if count != 0 && value != common {
			return false
		}
		common = value
		count++
		clear(stanza)
		return true
	}
	for scan.Scan() {
		line := strings.TrimSpace(scan.Text())
		if line == "" {
			if !flush() {
				return 0, "", errCPU
			}
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		if key != "processor" && !slices.Contains(fields, key) && !(arch == "amd64" && key == "microcode") {
			continue
		}
		if !ok || value == "" || stanza[key] != "" {
			return 0, "", errCPU
		}
		stanza[key] = value
	}
	if scan.Err() != nil || reader.N == 0 || !flush() || count == 0 {
		return 0, "", errCPU
	}
	return count, common, nil
}
