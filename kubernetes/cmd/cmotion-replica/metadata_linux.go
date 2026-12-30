package main

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// Verify the opened inode itself, including bind mounts on the same device.
func fileMount(f *os.File) (string, error) {
	fd := strconv.Itoa(int(f.Fd()))
	if err := metadata("/proc/self/fd/" + fd); err != nil {
		return "", err
	}
	info, err := os.ReadFile("/proc/self/fdinfo/" + fd)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(info), "\n") {
		if value, ok := strings.CutPrefix(line, "mnt_id:"); ok {
			id, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
			if err == nil && id != 0 {
				return strconv.FormatUint(id, 10), nil
			}
		}
	}
	return "", errors.New("cannot confirm replica mount")
}

func metadata(path string) error {
	n, err := syscall.Listxattr(path, nil)
	if err != nil {
		return err
	}
	if n != 0 {
		return errors.New("extended attributes and ACLs require a different replication protocol")
	}
	return nil
}
