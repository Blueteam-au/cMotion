package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRestoreToolchain(t *testing.T) {
	d := t.TempDir()
	t.Setenv("PATH", d)
	put := func(name, line string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(d, name), []byte("#!/bin/sh\necho '"+line+"'\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	put("tar", "tar (GNU tar) 1.35")
	if checkTools() == nil {
		t.Fatal("missing CRIU ignored")
	}
	put("criu", "Version: 4.1.1")
	if checkTools() == nil {
		t.Fatal("missing network restore helpers ignored")
	}
	put("iptables-restore", "")
	if checkTools() == nil {
		t.Fatal("missing IPv6 restore helper ignored")
	}
	put("ip6tables-restore", "")
	if err := checkTools(); err != nil {
		t.Fatal(err)
	}
	put("tar", "tar (busybox) 1.37.0")
	if checkTools() == nil {
		t.Fatal("BusyBox accepted for tmpfs restore")
	}
	_ = restoreTools()
	dirs := filepath.SplitList(restorePath)
	if os.Getenv("PATH") != restorePath || dirs[len(dirs)-1] != "/bin/aux" {
		t.Fatal("inherited unqualified PATH")
	}
}
