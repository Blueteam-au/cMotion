//go:build cmotion_pair

package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrivateFillTool(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	check(os.Chmod(dir, 0700))
	path := filepath.Join(dir, "criu")
	data := []byte("test helper")
	sum := fmt.Sprintf("%x", sha256.Sum256(data))
	owner := uint32(os.Geteuid())
	check(os.WriteFile(path, data, 0700))
	check(checkParallelBinary(dir, sum, owner))
	if checkParallelBinary(dir, strings.Repeat("b", 64), owner) == nil || checkParallelBinary(dir, sum, owner+1) == nil {
		t.Fatal("accepted wrong helper")
	}
	reject := func() {
		t.Helper()
		if checkParallelBinary(dir, sum, owner) == nil {
			t.Fatal("accepted untrusted tool path")
		}
	}
	check(os.Chmod(dir, 0777))
	reject()
	check(os.Chmod(dir, 0700))
	check(os.Chmod(path, 0711))
	reject()
	check(os.Chmod(path, 0700))
	second := filepath.Join(dir, "tar")
	check(os.WriteFile(second, data, 0700))
	reject()
	check(os.Remove(second))
	link := filepath.Join(t.TempDir(), "foreign")
	check(os.Link(path, link))
	reject()
	check(os.Remove(path))
	check(os.Symlink(link, path))
	reject()
}

func TestFillEvidence(t *testing.T) {
	const ok = "(03.919195)    191: Parallel local fill 1070649344 bytes in 1074 jobs across 4 workers\n"
	const pages = 1074450432
	for _, want := range []int{4, 8} {
		line := strings.Replace(ok, "4 workers", fmt.Sprintf("%d workers", want), 1)
		n, jobs, workers, e := checkFillLog(strings.NewReader("unrelated\n"+line+"more details\n"), pages)
		if e != nil || n != 1070649344 || jobs != 1074 || workers != want {
			t.Fatalf("missing proof %v %v %v %v", n, jobs, workers, e)
		}
	}
	cases := []string{"", ok + ok, "unexpected " + ok, ok + "Parallel local fill\n", strings.Repeat("?", 65537) + "\n" + ok}
	for _, change := range [][2]string{{"4 workers", "3 workers"}, {"4 workers", "08 workers"}, {"4 workers", "48 workers"}, {"1074 jobs", "1 jobs"}, {"1074 jobs", "65537 jobs"},
		{"1070649344", "1070649345"}, {"1070649344", "1082130432"}, {"1070649344", "4096"},
		{"1070649344", "99999999999999999999999999999"}} {
		cases = append(cases, strings.Replace(ok, change[0], change[1], 1))
	}
	for i, v := range cases {
		if _, _, _, e := checkFillLog(strings.NewReader(v), pages); e == nil {
			t.Fatalf("accepted invalid completion %d", i)
		}
	}
}
