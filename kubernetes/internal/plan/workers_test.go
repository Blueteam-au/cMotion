package plan

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

func workerHost() workerstatus.Host {
	hash := workerstatus.Hash
	return workerstatus.Host{
		Arch: "arm64", PageBytes: 4096, Processors: 4, Kernel: hash("kernel", "6.10"),
		CPU: hash("cpu-arm64", "cpu"), Controllers: hash("cgroup2", "cpu memory pids"),
		LSM: hash("lsm", "capability"), Runc: hash("tool", "runc"), CRIU: hash("tool", "criu"),
	}
}

func workerSample(t *testing.T, name, uid, boot string, h workerstatus.Host, now time.Time) workerstatus.Receipt {
	t.Helper()
	row, err := workerstatus.New(name, uid, boot, h, now)
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func TestWorkerComparisonIsScopedAndPrivate(t *testing.T) {
	now := time.Now()
	for _, test := range []struct {
		name string
		edit func(*workerstatus.Host)
	}{
		{"match", nil},
		{"cpu", func(h *workerstatus.Host) { h.CPU = h.Kernel }},
		{"pages", func(h *workerstatus.Host) { h.PageBytes = 65536 }},
		{"count", func(h *workerstatus.Host) { h.Processors++ }},
		{"controllers", func(h *workerstatus.Host) { h.Controllers = h.CPU }},
		{"criu", func(h *workerstatus.Host) { h.CRIU = h.CPU }},
		{"runc", func(h *workerstatus.Host) { h.Runc = h.CPU }},
		{"lsm", func(h *workerstatus.Host) { h.LSM = h.CPU }},
		{"unknown", func(h *workerstatus.Host) { h.LSM = "" }},
		{"kernel", func(h *workerstatus.Host) { h.Kernel = workerstatus.Hash("kernel", "6.11") }},
		{"same-boot", func(*workerstatus.Host) {}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, o := mountCluster()
			src, dst := workerHost(), workerHost()
			boot := secondBoot
			if test.edit != nil {
				test.edit(&dst)
			}
			if test.name == "kernel" {
				c["nodes b"] = strings.ReplaceAll(c["nodes b"], "6.10", "6.11")
			}
			if test.name == "same-boot" {
				boot = firstBoot
				c["nodes b"] = strings.ReplaceAll(c["nodes b"], secondBoot, firstBoot)
			}
			o.Workers = []workerstatus.Receipt{
				workerSample(t, "b", secondNode, boot, dst, now),
				workerSample(t, "a", firstNode, firstBoot, src, now),
			}
			r, err := Inspect(context.Background(), c, o)
			if err != nil || r.Executable || len(r.WorkerChecks) != 1 || r.WorkerChecks[0].Source != r.Subject ||
				len(r.Pods) == 0 || r.WorkerChecks[0].Matches() != (test.edit == nil) {
				t.Fatal(r.WorkerChecks, err)
			}
			for _, blockers := range [][]string{r.Blockers, r.Pods[0].Blockers} {
				if strings.Contains(strings.Join(blockers, "|"), "worker compatibility") != (test.edit != nil) {
					t.Fatal(blockers)
				}
			}
			out, _ := json.Marshal(r)
			for _, private := range []string{firstBoot, secondBoot, o.Workers[0].Boot, src.Kernel, src.CPU, src.Controllers, src.LSM, src.Runc, src.CRIU} {
				if strings.Contains(string(out), private) {
					t.Fatal("leaked worker information")
				}
			}
		})
	}
}

func TestWorkerObservationCannotReplaceAnotherBootOrHost(t *testing.T) {
	c, o := mountCluster()
	now := time.Now()
	host := workerHost()
	a := workerSample(t, "a", firstNode, firstBoot, host, now)
	b := workerSample(t, "b", secondNode, secondBoot, host, now)
	dst := func(when time.Time) workerstatus.Receipt {
		return workerSample(t, "b", secondNode, secondBoot, host, when)
	}
	alt := host
	alt.Arch = "amd64"
	other := host
	other.Kernel = workerstatus.Hash("kernel", "6.15")
	corrupt := b
	corrupt.PageBytes = 16384
	for _, set := range [][]workerstatus.Receipt{
		{}, {a}, {a, a}, {a, b, a}, {a, corrupt},
		{a, workerSample(t, "c", secondNode, secondBoot, host, now)},
		{a, workerSample(t, "b", firstNode, secondBoot, host, now)},
		{a, workerSample(t, "b", secondNode, firstBoot, host, now)},
		{a, workerSample(t, "b", secondNode, secondBoot, alt, now)},
		{a, workerSample(t, "b", secondNode, secondBoot, other, now)},
		{a, dst(now.Add(10 * time.Second))},
		{a, dst(now.Add(-32 * time.Second))},
		{workerSample(t, "a", firstNode, firstBoot, host, now.Add(-3*time.Minute)), dst(now.Add(-3 * time.Minute))},
	} {
		o.Workers = set
		if _, err := Inspect(context.Background(), c, o); err == nil || !strings.Contains(err.Error(), "worker observations") {
			t.Fatal("expected worker refusal", err)
		}
	}
}
