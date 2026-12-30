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
// The K3s image keeps both netfilter restore helpers in /bin/aux.
// Check this fixed directory last so it cannot shadow GNU tar or CRIU.
const restorePath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/bin/aux"

func restoreTools() error {
	if err := os.Setenv("PATH", restorePath); err != nil {
		return err
	}
	return checkTools()
}

func checkTools() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, tool := range []string{"criu", "iptables-restore", "ip6tables-restore"} {
		if _, err := exec.LookPath(tool); err != nil {
			return errors.New("missing " + tool + " in the restore helper path")
		}
	}
	output, err := exec.CommandContext(ctx, "tar", "--version").Output()
	if err != nil || !bytes.HasPrefix(output, []byte("tar (GNU tar) ")) {
		return errors.New("CRIU tmpfs restore requires GNU tar in the restore helper path")
	}
	return nil
}
