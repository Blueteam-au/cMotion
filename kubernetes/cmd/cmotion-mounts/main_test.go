package main

import (
	"bytes"
	"errors"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
)

func TestTwoStableObservations(t *testing.T) {
	const worker = "11111111-1111-1111-1111-111111111111"
	const boot = "22222222-2222-2222-2222-222222222222"
	args := []string{"inspect", "--node", "worker-a", "--node-uid", worker, "--kubelet-pid", "27"}
	good := observation{boot: boot, ns: "mnt:[18]", entries: []mountstate.Entry{}}
	replaced := good
	replaced.table[0]++
	for _, other := range []observation{
		good,
		replaced,
		{worker, good.ns, good.entries, good.table},
		{boot, "mnt:[19]", good.entries, good.table},
		{boot, good.ns, []mountstate.Entry{mountstate.Stage("csi.test", "disk", true)}, good.table},
	} {
		var b bytes.Buffer
		calls := 0
		err := inspect(args, &b, func(pid int) (observation, error) {
			if pid != 27 {
				t.Fatal(pid)
			}
			calls++
			if calls == 1 {
				return good, nil
			}
			return other, nil
		})
		if calls != 2 {
			t.Fatal("missing recheck")
		}
		if other.boot == boot && other.ns == good.ns && other.table == good.table && len(other.entries) == 0 {
			if err != nil {
				t.Fatal(err)
			}
			rows, err := mountstate.Read(&b)
			if err != nil || len(rows) != 1 || len(rows[0].Entries) != 0 {
				t.Fatal("invalid receipt")
			}
		} else if !errors.Is(err, errChange) || b.Len() != 0 {
			t.Fatal("accepted inconsistent readings")
		}
	}
	for _, bad := range [][]string{nil, args[:5], append(args, "--path", "/tmp"), {"inspect", "--node", "a", "--node-uid", worker, "--kubelet-pid", "-1"}} {
		if err := inspect(bad, &bytes.Buffer{}, func(int) (observation, error) { t.Fatal("unexpected read"); return good, nil }); err == nil {
			t.Fatal(bad)
		}
	}
}
