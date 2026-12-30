package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"syscall"
)

// Bind paired observations to the same boot, mount namespace, local
// containerd socket and cgroup view. Never disclose these inputs.
func localScope(r request) (string, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil || len(boot) != 37 {
		return "", errScope
	}
	identity := sha256.New()
	identity.Write(boot)
	for _, path := range []string{"/proc/self/ns/mnt", r.socket, "/sys/fs/cgroup"} {
		info, err := os.Stat(path)
		if err != nil || path == r.socket && info.Mode()&os.ModeSocket == 0 {
			return "", errScope
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return "", errScope
		}
		fmt.Fprintf(identity, "%s:%d:%d\n", path, stat.Dev, stat.Ino)
	}
	if err := r.checkGroups(os.DirFS("/sys/fs/cgroup")); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", identity.Sum(nil)), nil
}
