package migration

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// The controller sees one owner and one transaction. Each service has its
// own worker, SSH stream, CRIU parent chain and Docker runtime. Wait for
// EVERY reply, including when an operation has only partially succeeded.
type projectEndpoints struct {
	plan  *projectPlan
	peers []endpoints
	all   []int
}

type memberStats struct {
	ReadbackBytes int64 `json:"readbackBytes,omitempty"`
	ReadbackMS    int64 `json:"readbackMs,omitempty"`
	Bytes         int64 `json:"bytes"`
	ElapsedMS     int64 `json:"elapsedMs"`
	PayloadMS     int64 `json:"payloadMs"`
}

func parallel(n int, fn func(int) error) error {
	if n == 1 {
		return fn(0)
	}
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { errs[i] = fn(i) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

func connectProject(p *projectPlan, open func(member) (endpoints, error)) (*projectEndpoints, error) {
	e := &projectEndpoints{plan: p, peers: make([]endpoints, len(p.members))}
	for i := range p.members {
		e.all = append(e.all, i)
	}
	connect := func(i int) error {
		peer, err := open(p.members[i])
		if err != nil {
			return fmt.Errorf("connect service %s: %w", p.members[i].name, err)
		}
		e.peers[i] = peer
		return nil
	}
	// Slot zero holds the global worker lock for the entire session.
	if err := connect(0); err != nil {
		return nil, err
	}
	if err := parallel(len(e.all)-1, func(i int) error { return connect(i + 1) }); err != nil {
		e.close()
		return nil, err
	}
	return e, nil
}

func (e *projectEndpoints) close() {
	_ = parallel(len(e.all)-1, func(i int) error {
		if peer := e.peers[i+1]; peer != nil {
			peer.close()
		}
		return nil
	})
	e.peers[0].close()
}

func (e *projectEndpoints) call(node string, r Request) (Reply, error) {
	batches := [][]int{e.all}
	switch r.Op {
	case "prepare", "bootstrap", "restart", "restart-owner", "resume":
		if _, err := e.peers[0].call(node, Request{Op: "network"}); err != nil {
			return Reply{}, err
		}
	}
	switch r.Op {
	case "bootstrap", "restart", "restart-owner":
		batches = e.plan.levels
	case "shutdown":
		batches = slices.Clone(e.plan.levels)
		slices.Reverse(batches)
	}
	digests := make([][2]string, len(e.all))
	replies := make([]Reply, len(e.all))
	for level, batch := range batches {
		if err := parallel(len(batch), func(k int) error {
			i := batch[k]
			m := e.plan.members[i]
			reply, err := e.peers[i].call(node, r)
			replies[i] = reply
			if err == nil && level+1 < len(batches) && r.Op != "shutdown" {
				_, err = e.peers[i].call(node, Request{Op: "probe"})
			}
			if err != nil {
				return fmt.Errorf("service %s: %w", m.name, err)
			}
			digests[i][0] = m.name
			switch r.Op {
			case "probe":
				if reply.Digest == "" {
					return fmt.Errorf("missing readiness for %s", m.name)
				}
				if m.spec.MatchBody {
					digests[i][1] = reply.Digest
				}
			case "check":
				digests[i][1] = reply.Compatibility
			}
			return nil
		}); err != nil {
			return mergeTraces(replies), err
		}
	}
	// Bind each digest to its service name and keep the ordering stable.
	if r.Op == "probe" || r.Op == "check" {
		b, _ := json.Marshal(digests)
		digest := fmt.Sprintf("%x", sha256.Sum256(b))
		if r.Op == "probe" {
			return Reply{Digest: digest}, nil
		}
		return Reply{Compatibility: digest}, nil
	}
	return mergeTraces(replies), nil
}

func mergeTraces(replies []Reply) (result Reply) {
	for _, rep := range replies {
		if rep.HugePages != nil {
			if result.HugePages == nil {
				result.HugePages = make(map[string]HugePageTrace)
			}
			maps.Copy(result.HugePages, rep.HugePages)
		}
		if rep.Stops != nil {
			if result.Stops == nil {
				result.Stops = make(map[string]StopTrace)
			}
			maps.Copy(result.Stops, rep.Stops)
		}
	}
	return result
}

func (e *projectEndpoints) copyMember(i int, r Request) (out stats, err error) {
	m := e.plan.members[i]
	count := 1
	if r.Layer == "disk" {
		count = len(m.mounts)
	}
	for mount := range count {
		req := r
		req.Mount = mount
		s, err := e.peers[i].copy(req)
		out.Bytes += s.Bytes
		out.saved += s.saved
		out.Files += s.Files
		out.Elapsed += s.Elapsed
		out.Payload += s.Payload
		out.ReadbackBytes += s.ReadbackBytes
		out.ReadbackMS += s.ReadbackMS
		if err != nil {
			return out, fmt.Errorf("service %s %s %d: %w", m.name, r.Layer, mount, err)
		}
	}

	return out, nil
}

func (e *projectEndpoints) copy(r Request) (stats, error) {
	start := time.Now()
	per := make([]stats, len(e.all))
	err := parallel(len(e.all), func(i int) error {
		s, err := e.copyMember(i, r)
		per[i] = s
		return err
	})
	total := e.aggregate(r.Layer, per)
	total.Elapsed = time.Since(start)
	return total, err
}

// Each worker owns a separate stream. As soon as a member's disks are
// verified it can stage its memory, including the diskless members at
// time zero. Join every stream before the project fence and restore.
func (e *projectEndpoints) finalTransfers(round int) (stats, stats, error) {
	disks, memories := make([]stats, len(e.all)), make([]stats, len(e.all))
	err := parallel(len(e.all), func(i int) error {
		disk, err := e.copyMember(i, Request{Layer: "disk", Round: round, Final: true})
		disks[i] = disk
		if err != nil {
			return err
		}
		memory, err := e.copyMember(i, Request{Layer: "memory", Round: round, Final: true})
		memories[i] = memory
		return err
	})
	return e.aggregate("disk", disks), e.aggregate("memory", memories), err
}

func (e *projectEndpoints) aggregate(layer string, per []stats) stats {
	total := stats{members: make(map[string]memberStats)}
	for i, s := range per {
		if layer == "disk" && len(e.plan.members[i].mounts) == 0 {
			continue
		}
		total.Elapsed = max(total.Elapsed, s.Elapsed)
		total.Bytes += s.Bytes
		total.saved += s.saved
		total.Files += s.Files
		// Parallel services finish at different times. The wall clock and
		// slowest stream, not a sum of concurrent timings, govern admission.
		total.Payload = max(total.Payload, s.Payload)
		total.ReadbackBytes += s.ReadbackBytes
		total.ReadbackMS = max(total.ReadbackMS, s.ReadbackMS)
		total.members[e.plan.members[i].name] = memberStats{Bytes: s.Bytes, ElapsedMS: ms(s.Elapsed), PayloadMS: ms(s.Payload), ReadbackBytes: s.ReadbackBytes, ReadbackMS: s.ReadbackMS}
	}
	return total
}
