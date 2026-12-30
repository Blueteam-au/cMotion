package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

const x86 = `processor : 0
vendor_id : Example
cpu family : 6
model : 42
model name : Example processor
stepping : 4
microcode : 0x1
cpu MHz : 3000
flags : sse avx fpu
`
const arm = `processor : 0
Features : asimd fp aes
CPU implementer : 0x41
CPU architecture : 8
CPU variant : 0
CPU part : 0x000
CPU revision : 1
`

func TestProcessors(t *testing.T) {
	for arch, raw := range map[string]string{"amd64": x86, "arm64": arm} {
		n, hash, err := processors(strings.NewReader(raw), arch)
		if err != nil || n != 1 || len(hash) != 64 {
			t.Fatal(arch, err)
		}
		second := strings.NewReplacer("processor : 0", "processor : 1", "sse avx", "avx sse", "asimd fp", "fp asimd", "3000", "2000").Replace(raw)
		n, other, err := processors(strings.NewReader(raw+"\n"+second), arch)
		if err != nil || n != 2 || hash != other {
			t.Fatal(arch, err)
		}
		for _, bad := range []string{"", raw + "\n" + raw, second, raw + second, raw + "processor : 1",
			strings.Replace(raw, "processor : 0", "", 1), raw + "\n" + strings.NewReplacer("avx", "sse", "aes", "fp").Replace(second),
			raw + "\n" + strings.NewReplacer("avx", "avx2", "aes", "atomics").Replace(second),
			raw + "\n" + strings.NewReplacer("0x1", "0x2", "0x41", "0x61").Replace(second)} {
			if _, _, err := processors(strings.NewReader(bad), arch); err != errCPU {
				t.Fatalf("accepted malformed %s processor list %q", arch, bad)
			}
		}
	}
	if _, _, err := processors(strings.NewReader(arm), "386"); err != errCPU {
		t.Fatal(err)
	}
}

func TestFingerprintRequiresNativeELF(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "runc")
	write := func(data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0700); err != nil {
			t.Fatal(err)
		}
	}
	header := make([]byte, 128)
	copy(header, "\x7fELF\x02\x01\x01")
	binary.LittleEndian.PutUint16(header[16:], 3)
	binary.LittleEndian.PutUint16(header[18:], 183)
	write(header)
	sum := sha256.Sum256(header)
	if got, err := fingerprint(path, "runc", "arm64"); err != nil || got != hex.EncodeToString(sum[:]) {
		t.Fatal(got, err)
	}
	for _, tc := range [][3]string{{"runc", "runc", "arm64"}, {dir + "/./runc", "runc", "arm64"}, {dir, "runc", "arm64"},
		{path, "criu", "arm64"}, {path, "runc", "amd64"}, {path, "runc", "386"}} {
		if _, err := fingerprint(tc[0], tc[1], tc[2]); err != errTool {
			t.Fatal(tc, err)
		}
	}
	for _, idx := range []int{0, 4, 5, 6, 16, 18} {
		bad := bytes.Clone(header)
		bad[idx] = 0
		write(bad)
		if _, err := fingerprint(path, "runc", "arm64"); err != errTool {
			t.Fatal(idx, err)
		}
	}
	write([]byte("#!/bin/sh\nexit 0"))
	if _, err := fingerprint(path, "runc", "arm64"); err != errTool {
		t.Fatal("accepted launcher")
	}
	header[16], header[18] = 2, 62
	write(header)
	if _, err := fingerprint(path, "runc", "amd64"); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := fingerprint(path, "runc", "amd64"); err != errTool {
		t.Fatal("accepted non-executable")
	}
}

func TestInspectDoubleRead(t *testing.T) {
	args := strings.Fields("inspect --node worker-01 --node-uid 11111111-1111-1111-1111-111111111111 --runc /bin/runc --criu /bin/criu")
	sample := view{boot: "22222222-2222-2222-2222-222222222222", host: workerstatus.Host{
		Arch: "arm64", Kernel: workerstatus.Hash("kernel", "private-kernel"), PageBytes: 4096, Processors: 2,
		CPU: workerstatus.Hash("cpu", "private-cpu"), Controllers: workerstatus.Hash("cgroup2", "cpu pids memory"),
		CRIU: workerstatus.Hash("bin", "criu"), Runc: workerstatus.Hash("bin", "runc")}}
	var output bytes.Buffer
	for _, mode := range []string{"usage", "read", "changed", "success"} {
		calls := 0
		input := args
		if mode == "usage" {
			input = args[1:]
		}
		err := inspect(input, &output, func(r, c string) (view, error) {
			if r != "/bin/runc" || c != "/bin/criu" {
				t.Fatal("paths changed")
			}
			calls++
			v := sample
			if mode == "read" {
				return view{}, errHost
			}
			if mode == "changed" && calls == 2 {
				v.boot = "33333333-3333-3333-3333-333333333333"
			}
			return v, nil
		})
		if mode != "success" {
			if err == nil || output.Len() != 0 {
				t.Fatal("partial observation", mode)
			}
			continue
		}
		if err != nil || calls != 2 || strings.Contains(output.String(), sample.boot) || strings.Contains(output.String(), "private-") ||
			strings.Contains(output.String(), "/bin/") {
			t.Fatal(mode, err)
		}
		rows, err := workerstatus.Read(&output)
		if err != nil || len(rows) != 1 || rows[0].Host != sample.host {
			t.Fatal(err)
		}
	}
}
