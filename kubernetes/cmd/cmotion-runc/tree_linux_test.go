//go:build linux && go1.26

package main

import (
	"crypto/sha256"
	"os"
	"slices"
	"testing"
)

func TestTreeMembership(t *testing.T) {
	dir := t.TempDir()
	write := func(name, contents string) {
		if err := os.WriteFile(dir+"/"+name, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("cgroup.stat", "nr_descendants 0\nnr_dying_descendants 0\n")
	for _, contents := range []string{"", "10", "2\n2\n", "bad\n123", "1\n20", "30\n-1"} {
		write("cgroup.procs", contents)
		if _, err := readPIDs(dir); err == nil {
			t.Fatal("unexpected task set", contents)
		}
	}
	write("cgroup.procs", "153\n20\n")
	ids, err := readPIDs(dir)
	if err != nil || !slices.Equal(ids, []int{20, 153}) {
		t.Fatal(ids, err)
	}
	write("cgroup.stat", "nr_descendants 1\n")
	if _, err := readPIDs(dir); err == nil {
		t.Fatal("accepted nested cgroups")
	}
	if sum, err := executable(dir + "/cgroup.procs"); err != nil || sum != sha256.Sum256([]byte("153\n20\n")) {
		t.Fatal(err)
	}
	if _, err := executable(dir); err == nil {
		t.Fatal("accepted directory as an executable")
	}
}
