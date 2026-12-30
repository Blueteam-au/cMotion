package workerstatus

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const (
	uid  = "11111111-1111-1111-1111-111111111111"
	boot = "22222222-2222-2222-2222-222222222222"
)

func TestCanonicalObservations(t *testing.T) {
	h := Host{Arch: "amd64", Processors: 2, PageBytes: 4096, CPU: Hash("cpu", "123"), Kernel: Hash("kernel", "6.10"),
		Controllers: Hash("cgroup2", "cpu memory pids"), CRIU: Hash("bin", "criu"), Runc: Hash("bin", "runc")}
	now := time.Unix(123456789, 0)
	r, err := New("worker-a.local", uid, boot, h, now)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(r)
	row := string(data)
	samples, err := Read(strings.NewReader(row + "\n"))
	if err != nil || len(samples) != 1 || samples[0] != r || strings.Contains(row, boot) {
		t.Fatal("worker receipt did not round-trip")
	}
	for _, d := range []time.Duration{-5001 * time.Millisecond, -5 * time.Second, 0, 2 * time.Minute, 2*time.Minute + time.Millisecond} {
		if r.Matches(r.Node, uid, boot, h.Arch, "6.10", now.Add(d)) != (d >= -5*time.Second && d <= 2*time.Minute) {
			t.Fatal(d)
		}
	}
	for _, s := range []string{"", row + row, row + "!", row + strings.Repeat(" ", 1<<20), strings.Replace(row, `"lsm":""`, `"lsm":null`, 1),
		strings.Replace(row, `"lsm":"",`, "", 1), strings.Replace(row, `"cpu":`, `"CPU":`, 1),
		strings.Replace(row, `"lsm":""`, `"lsm":"","lsm":""`, 1),
		strings.Replace(row, `"lsm":""`, `"x":true,"lsm":""`, 1), strings.Replace(row, h.CPU, h.CRIU, 1)} {
		if rows, err := Read(strings.NewReader(s)); err != ErrInvalid || rows != nil {
			t.Fatal("accepted corrupt worker observations")
		}
	}
	for _, edit := range []func(*Receipt){
		func(s *Receipt) { s.Schema = "new" }, func(s *Receipt) { s.Node = "BAD" }, func(s *Receipt) { s.UID = "1" },
		func(s *Receipt) { s.Boot = "raw" }, func(s *Receipt) { s.LSM = "raw" }, func(s *Receipt) { s.CRIU = h.Runc },
		func(s *Receipt) { s.Processors = 0 }, func(s *Receipt) { s.PageBytes = 16384 }, func(s *Receipt) { s.Arch = "wasm" },
		func(s *Receipt) { s.ObservedAtMS = 0 }, func(s *Receipt) { s.Controllers = "" },
	} {
		bad := r
		edit(&bad)
		bad.Checksum = bad.checksum()
		if bad.valid() {
			t.Fatal("accepted invalid observation")
		}
	}
	if _, err := New("worker-a", uid, "", h, now); err != ErrInvalid {
		t.Fatal("missing boot")
	}
}
