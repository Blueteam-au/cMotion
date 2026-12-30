//go:build cmotion_pair

package main

import "testing"

func TestDedicatedSession(t *testing.T) {
	p := pairPermit{Boot: "c0c0c0c0-1234-5678-abcd-990011223344", Peer: "cbcbcbcb-1234-5678-abcd-990011223344", SourceUID: srcUID, UID: dstUID, Tx: cid, Deadline: 1200}
	task := ticket{SourceUID: srcUID, SessionIP: "10.42.250.21", Target: profile{
		SystemdCgroup: true, QoS: "Burstable", Container: "redis", Image: sessionImage, Digest: cid, UID: dstUID, Pod: "copy-" + cid[:12],
	}}
	if !p.valid(task, p.Boot, 1100) {
		t.Fatal("valid dedicated lab permission")
	}
	for _, mutate := range []func(*pairPermit, *ticket){
		func(q *pairPermit, _ *ticket) { q.Boot = q.Peer },
		func(q *pairPermit, _ *ticket) { q.Peer = q.Boot },
		func(q *pairPermit, _ *ticket) { q.UID = srcUID },
		func(q *pairPermit, _ *ticket) { q.Deadline = 1100 },
		func(q *pairPermit, _ *ticket) { q.Deadline = 1221 },
		func(q *pairPermit, _ *ticket) { q.Tx = "wrong" },
		func(_ *pairPermit, v *ticket) { v.Target.CSI = true },
		func(_ *pairPermit, v *ticket) { v.Target.Pod = "other" },
		func(_ *pairPermit, v *ticket) { v.Target.SystemdCgroup = false },
		func(_ *pairPermit, v *ticket) { v.Target.Image = "different" },
		func(_ *pairPermit, v *ticket) { v.SessionIP = "10.80.2.21" },
		func(_ *pairPermit, v *ticket) { v.SessionIP = "10.42.0.21" },
	} {
		q, v := p, task
		mutate(&q, &v)
		if q.valid(v, p.Boot, 1100) {
			t.Fatal("unqualified permission")
		}
	}
}
