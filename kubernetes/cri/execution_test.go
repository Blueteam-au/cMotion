package main

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus/testfixture"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/restorefs"
)

func TestExecutionScope(t *testing.T) {
	r, err := inspectFixture(t, sample(), false)
	if err != nil {
		t.Fatal(err)
	}
	id := r.Identity
	pid := strconv.Itoa(id.PID)
	status := "proc/" + pid + "/status"
	for _, leaf := range ocistatus.CgroupPaths(id.UID, id.ID) {
		f := ocistatus.Facts{SandboxLayout: true, NonRoot: true, QoS: leaf.QoS, CgroupDriver: "cgroupfs"}
		if leaf.Systemd {
			f.CgroupDriver = "systemd"
		}
		members := "sys/fs/cgroup" + leaf.Kernel + "/cgroup.procs"
		good := fstest.MapFS{
			members: {Data: []byte(pid + "\n")},
			status:  {Data: []byte("PPid:\t4\nNSpid:\t" + pid + "\t1\n")},
		}
		if got, err := executionScope(good, id, f); err != nil || got != leaf.Kernel {
			t.Fatal("wrong cgroup", err)
		}
		for _, change := range []func(fstest.MapFS, *cristatus.Identity, *ocistatus.Facts){
			func(fs fstest.MapFS, _ *cristatus.Identity, _ *ocistatus.Facts) { delete(fs, members) },
			func(fs fstest.MapFS, _ *cristatus.Identity, _ *ocistatus.Facts) {
				fs[members] = &fstest.MapFile{Data: []byte(pid + "\n123")}
			},
			func(fs fstest.MapFS, _ *cristatus.Identity, _ *ocistatus.Facts) {
				fs[status] = &fstest.MapFile{Data: []byte("NSpid: " + pid + " 2")}
			},
			func(fs fstest.MapFS, _ *cristatus.Identity, _ *ocistatus.Facts) {
				fs[status] = &fstest.MapFile{Data: []byte("NSpid: " + pid + " 1\nNSpid: " + pid + " 1")}
			},
			func(_ fstest.MapFS, i *cristatus.Identity, _ *ocistatus.Facts) { i.Attempt++ },
			func(_ fstest.MapFS, i *cristatus.Identity, _ *ocistatus.Facts) { i.SandboxAttempt++ },
			func(_ fstest.MapFS, i *cristatus.Identity, _ *ocistatus.Facts) { i.PID++ },
			func(_ fstest.MapFS, _ *cristatus.Identity, f *ocistatus.Facts) { f.NonRoot = false },
			func(_ fstest.MapFS, _ *cristatus.Identity, f *ocistatus.Facts) { f.SandboxLayout = false },
			func(_ fstest.MapFS, _ *cristatus.Identity, f *ocistatus.Facts) { f.CgroupDriver = "unknown" },
		} {
			fs, i, facts := fstest.MapFS{members: good[members], status: good[status]}, id, f
			change(fs, &i, &facts)
			if _, err := executionScope(fs, i, facts); err == nil {
				t.Fatal("foreign task accepted")
			}
		}
	}
}

func TestExecutionSampling(t *testing.T) {
	r, err := parse([]string{"inspect", "--audit-execution", "--pod-uid", testUID, "--container-id", testID})
	if err != nil || !r.auditExecution || !r.auditOCI {
		t.Fatal("missing audit flags")
	}
	id, err := inspectFixture(t, sample(), false)
	if err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("d", 64)
	for _, last := range []string{key, "", strings.Repeat("f", 64), "failure", "pivot"} {
		f := sample()
		f.task.Info["info"] = strings.Replace(testInfo, `{"process":{"env":["hidden=secret"]}}`, testfixture.Spec(id.Target()), 1)
		reads := 0
		got, err := r.inspectWith(t.Context(), f.client(t), func(task cristatus.Identity, facts ocistatus.Facts) (string, error) {
			if task != id.Identity || !facts.NonRoot || facts.QoS != "Burstable" {
				t.Fatal("wrong process")
			}
			reads++
			if reads == 1 {
				return key, nil
			}
			if last == "pivot" {
				return "", errors.Join(restorefs.ErrPivot, errors.New("private details"))
			}
			if last == "failure" {
				return "", errors.New("private details")
			}
			return last, nil
		})
		if reads != 2 {
			t.Fatal("expected two reads", reads, err)
		}
		if last != key {
			expected := errExecution
			if last == "pivot" {
				expected = restorefs.ErrPivot
			}
			if err != expected || got != (cristatus.Receipt{}) {
				t.Fatal("unconfirmed execution", err)
			}
			continue
		}
		if err != nil || got.OCI.ExecutionKey != key || !got.OCI.ExecutionLayout || !got.Valid() {
			t.Fatal("invalid result", err)
		}
		body, _ := json.Marshal(got)
		rows, err := cristatus.Read(strings.NewReader(string(body)))
		if err != nil || len(rows) != 1 || rows[0] != got {
			t.Fatal("receipt round trip", err)
		}
		got.PID++
		if got.Valid() {
			t.Fatal("layout reused under different host PID")
		}
		if _, err := cristatus.Read(strings.NewReader(strings.Replace(string(body), key, strings.Repeat("c", 64), 1))); err == nil {
			t.Fatal("execution digest substitution")
		}
	}
}
