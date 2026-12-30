// Command cmotion-worker reads the local worker's Linux compatibility
// facts twice. It never runs a tool or reads a workload or provider socket.
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

var (
	errHost = errors.New("expected Linux with a readable kernel, boot identity and cgroup v2 controllers")
	errTool = errors.New("expected a trusted absolute path to a native executable named runc or criu")
)

func fingerprint(path, tool, arch string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Base(path) != tool {
		return "", errTool
	}
	prior, err := os.Stat(path)
	if err != nil || !prior.Mode().IsRegular() || prior.Mode().Perm()&0111 == 0 || prior.Size() < 64 || prior.Size() > 256<<20 {
		return "", errTool
	}
	f, err := os.Open(path)
	if err != nil {
		return "", errTool
	}
	defer f.Close()
	first, err := f.Stat()
	if err != nil || !os.SameFile(first, prior) || first.Size() != prior.Size() {
		return "", errTool
	}
	hash := sha256.New()
	header := make([]byte, 64)
	input := io.TeeReader(io.LimitReader(f, prior.Size()+1), hash)
	if _, err = io.ReadFull(input, header); err != nil || string(header[:7]) != "\x7fELF\x02\x01\x01" {
		return "", errTool
	}
	machine := binary.LittleEndian.Uint16(header[18:20])
	kind := binary.LittleEndian.Uint16(header[16:18])
	if kind != 2 && kind != 3 || !(arch == "amd64" && machine == 62 || arch == "arm64" && machine == 183) {
		return "", errTool
	}
	size, err := io.Copy(io.Discard, input)
	if err != nil || size+int64(len(header)) != prior.Size() {
		return "", errTool
	}
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(prior, after) || prior.Size() != after.Size() || !after.ModTime().Equal(prior.ModTime()) || prior.Mode() != after.Mode() {
		return "", errTool
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func read(path string) (string, error) {
	value, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	clean := strings.TrimSpace(string(value))
	if clean == "" {
		return "", errHost
	}
	return clean, nil
}

type view struct {
	host workerstatus.Host
	boot string
}

func collect(runc, criu string) (view, error) {
	var v view
	if runtime.GOOS != "linux" {
		return v, errHost
	}
	h := &v.host
	h.Arch, h.PageBytes = runtime.GOARCH, os.Getpagesize()
	boot, err := read("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return view{}, errHost
	}
	v.boot = boot
	kernel, err := read("/proc/sys/kernel/osrelease")
	if err != nil {
		return view{}, errHost
	}
	h.Kernel = workerstatus.Hash("kernel", kernel)
	cpu, err := os.Open("/proc/cpuinfo")
	if err != nil {
		return view{}, errCPU
	}
	h.Processors, h.CPU, err = processors(cpu, h.Arch)
	cpu.Close()
	if err != nil {
		return view{}, err
	}
	raw, err := read("/sys/fs/cgroup/cgroup.controllers")
	if err != nil {
		return view{}, errHost
	}
	controllers := strings.Fields(raw)
	slices.Sort(controllers)
	for _, required := range []string{"cpu", "memory", "pids"} {
		if !slices.Contains(controllers, required) {
			return view{}, errHost
		}
	}
	h.Controllers = workerstatus.Hash("cgroup2", strings.Join(controllers, " "))
	lsm, err := read("/sys/kernel/security/lsm")
	if err == nil {
		h.LSM = workerstatus.Hash("lsm", lsm)
	} else if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, os.ErrPermission) {
		return view{}, errHost
	}
	h.Runc, err = fingerprint(runc, "runc", h.Arch)
	if err != nil {
		return view{}, err
	}
	h.CRIU, err = fingerprint(criu, "criu", h.Arch)
	if err != nil {
		return view{}, err
	}
	return v, nil
}

func inspect(args []string, out io.Writer, sample func(string, string) (view, error)) error {
	f := flag.NewFlagSet("inspect", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	node := f.String("node", "", "worker")
	uid := f.String("node-uid", "", "worker UID")
	runc := f.String("runc", "", "runc binary")
	criu := f.String("criu", "", "CRIU binary")
	if len(args) == 0 || args[0] != "inspect" || f.Parse(args[1:]) != nil || f.NArg() != 0 ||
		*node == "" || *uid == "" || *runc == "" || *criu == "" {
		return errors.New("usage: cmotion-worker inspect --node NAME --node-uid UID --runc /path/to/runc --criu /path/to/criu")
	}
	start := time.Now()
	before, err := sample(*runc, *criu)
	if err != nil {
		return err
	}
	after, err := sample(*runc, *criu)
	if err != nil || before != after || time.Since(start) > 30*time.Second {
		return errors.New("worker observations changed or timed out")
	}
	r, err := workerstatus.New(*node, *uid, before.boot, before.host, start)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(r)
}

func main() {
	if err := inspect(os.Args[1:], os.Stdout, collect); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
