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
		stats, e := checkFillLog(strings.NewReader("unrelated\n"+line+"more details\n"), pages, ticket{})
		if e != nil || stats != (fillStats{Bytes: 1070649344, Jobs: 1074, Workers: want}) {
			t.Fatalf("missing proof %+v %v", stats, e)
		}
	}
	cases := []string{"", ok + ok, "unexpected " + ok, ok + "Parallel local fill\n", strings.Repeat("?", 65537) + "\n" + ok}
	for _, change := range [][2]string{{"4 workers", "3 workers"}, {"4 workers", "08 workers"}, {"4 workers", "48 workers"}, {"1074 jobs", "1 jobs"}, {"1074 jobs", "65537 jobs"},
		{"1070649344", "1070649345"}, {"1070649344", "1082130432"}, {"1070649344", "4096"},
		{"1070649344", "99999999999999999999999999999"}} {
		cases = append(cases, strings.Replace(ok, change[0], change[1], 1))
	}
	for i, v := range cases {
		if _, e := checkFillLog(strings.NewReader(v), pages, ticket{}); e == nil {
			t.Fatalf("accepted invalid completion %d", i)
		}
	}
}

func TestEagerFillEvidenceIsBoundToRequestedMode(t *testing.T) {
	const serial = "(03.919195)    191: Parallel local fill 1070649344 bytes in 1074 jobs across 8 workers"
	const valid = serial + ", eager copy 1065353216 bytes\n"
	const pages = 1074450432
	stats, err := checkFillLog(strings.NewReader(valid), pages, ticket{EagerCopy: true})
	if err != nil || stats.EagerBytes != 1065353216 || stats.Workers != 8 {
		t.Fatalf("incorrect eager witness %+v %v", stats, err)
	}
	if _, err := checkFillLog(strings.NewReader(valid), pages, ticket{}); err == nil {
		t.Fatal("accepted unexpected copy method")
	}
	for _, bad := range []string{serial, valid + valid, serial + "\n" + valid, strings.Replace(valid, "8 workers", "4 workers", 1),
		strings.Replace(valid, "1065353216", "0", 1), strings.Replace(valid, "1065353216", "4096", 1),
		strings.Replace(valid, "1065353216", "1065353217", 1), strings.Replace(valid, "1065353216", "1073741824", 1),
		strings.Replace(valid, "1065353216", "99999999999999999999999", 1)} {
		if _, err := checkFillLog(strings.NewReader(bad), pages, ticket{EagerCopy: true}); err == nil {
			t.Fatalf("accepted unexpected proof %q", bad)
		}
	}
}

func TestPreloadEvidenceRequiresEightReadersAndExactMethod(t *testing.T) {
	const line = "(00.250000)      1: Parallel local fill 1070649344 bytes in 1074 jobs across 8 workers, preloaded 1065353216 bytes\n"
	const size = 1074450432
	tk := ticket{Preload: &preloadRequest{}}
	stats, err := checkFillLog(strings.NewReader(line), size, tk)
	if err != nil || stats.PreloadedBytes != 1065353216 || stats.EagerBytes != 0 {
		t.Fatalf("missing preload evidence %+v %v", stats, err)
	}
	for _, other := range []ticket{{}, {EagerCopy: true}, {EagerCopy: true, Preload: tk.Preload}} {
		if _, err = checkFillLog(strings.NewReader(line), size, other); err == nil {
			t.Fatal("wrong loader")
		}
	}
	for _, bad := range []string{line + line, strings.Replace(line, "preloaded", "eager copy", 1), strings.Replace(line, "8 workers", "4 workers", 1),
		strings.Replace(line, "1065353216", "1065353217", 1), strings.Replace(line, "1065353216", "1073741824", 1)} {
		if _, err = checkFillLog(strings.NewReader(bad), size, tk); err == nil {
			t.Fatal("accepted invalid preload")
		}
	}
}
