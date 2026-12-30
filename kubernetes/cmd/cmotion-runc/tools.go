package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"time"
)

// K3s prepends its private BusyBox directory in the shim environment. CRIU
// restores tmpfs with GNU tar options. Resolve helpers from administrator
// controlled locations in this adapter process only, never from the bundle.
const restorePath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

func restoreTools() error {
	if err := os.Setenv("PATH", restorePath); err != nil {
		return err
	}
	return checkTools()
}

func checkTools() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := exec.LookPath("criu"); err != nil {
		return errors.New("missing CRIU in the restore helper path")
	}
	output, err := exec.CommandContext(ctx, "tar", "--version").Output()
	if err != nil || !bytes.HasPrefix(output, []byte("tar (GNU tar) ")) {
		return errors.New("CRIU tmpfs restore requires GNU tar in the restore helper path")
	}
	return nil
}
