// Command cmotion-mounts observes a locally selected kubelet's mount view.
// No Kubernetes credentials, provider APIs, namespace changes or writes.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
)

var (
	errView   = errors.New("cannot verify local kubelet process, standard kubelet root or mount namespace")
	errChange = errors.New("unstable worker or mount inventory, inspect again")
)

type observation struct {
	boot, ns string
	entries  []mountstate.Entry
	table    [sha256.Size]byte
}

func collect(pid int) (observation, error) {
	var empty observation
	if runtime.GOOS != "linux" || pid <= 0 {
		return empty, errView
	}
	proc := "/proc/" + strconv.Itoa(pid)
	exe, err := os.Readlink(proc + "/exe")
	if err != nil || !slices.Contains([]string{"kubelet", "k3s", "k3s-server", "k3s-agent"}, filepath.Base(exe)) {
		return empty, errView
	}
	local, err := os.Readlink("/proc/self/ns/mnt")
	if err != nil {
		return empty, errView
	}
	ns, err := os.Readlink(proc + "/ns/mnt")
	if err != nil || local != ns {
		return empty, errView
	}
	for _, suffix := range []string{"", "/pods", "/plugins"} {
		info, err := os.Lstat(mountstate.KubeletRoot + suffix)
		if err != nil || !info.IsDir() {
			return empty, errView
		}
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return empty, errView
	}
	file, err := os.Open(proc + "/mountinfo")
	if err != nil {
		return empty, errView
	}
	defer file.Close()
	// Two publications at the same path can look identical to the planner.
	// Compare the entire kernel view locally, including changes of mount ID,
	// without recording any device or backend information in the receipt.
	hash := sha256.New()
	entries, err := mountstate.Scan(io.TeeReader(file, hash))
	if err != nil {
		return empty, err
	}
	return observation{strings.TrimSpace(string(boot)), ns, entries, [sha256.Size]byte(hash.Sum(nil))}, nil
}

func inspect(args []string, out io.Writer, read func(int) (observation, error)) error {
	flags := flag.NewFlagSet("inspect", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	node := flags.String("node", "", "")
	uid := flags.String("node-uid", "", "")
	pid := flags.Int("kubelet-pid", 0, "")
	if len(args) == 0 || args[0] != "inspect" || flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *node == "" || *uid == "" || *pid <= 0 {
		return errors.New("usage: cmotion-mounts inspect --node NAME --node-uid UID --kubelet-pid PID")
	}
	start := time.Now()
	first, err := read(*pid)
	if err != nil {
		return err
	}
	last, err := read(*pid)
	if err != nil {
		return err
	}
	if first.boot != last.boot || first.ns != last.ns || first.table != last.table ||
		!slices.Equal(first.entries, last.entries) || time.Since(start) > 5*time.Second {
		return errChange
	}
	r, err := mountstate.New(*node, *uid, first.boot, first.ns, first.entries, start)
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
