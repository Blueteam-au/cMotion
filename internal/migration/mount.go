package migration

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// Exit fences repeatedly need to prove a directory is unmounted. Holding
// both descriptors pins their mounts while comparing Linux mount IDs.
// A bind mount has its own ID even when it shares the parent's device.
// A different or uncertain identity always takes the full findmnt path.
func sharesParentMount(dir string) bool {
	if runtime.GOOS != "linux" || filepath.Dir(dir) == dir {
		return false
	}
	parent, err := os.Open(filepath.Dir(dir))
	if err != nil {
		return false
	}
	defer parent.Close()
	child, err := os.Open(dir)
	if err != nil {
		return false
	}
	defer child.Close()
	id := func(f *os.File) uint64 {
		data, err := os.ReadFile("/proc/self/fdinfo/" + strconv.FormatUint(uint64(f.Fd()), 10))
		if err != nil {
			return 0
		}
		return parseMountID(data)
	}
	mount := id(child)
	return mount != 0 && id(parent) == mount
}

func parseMountID(data []byte) uint64 {
	var found uint64
	for line := range strings.Lines(string(data)) {
		raw, ok := strings.CutPrefix(line, "mnt_id:")
		if !ok {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
		if err != nil || id == 0 || found != 0 {
			return 0
		}
		found = id
	}
	return found
}
