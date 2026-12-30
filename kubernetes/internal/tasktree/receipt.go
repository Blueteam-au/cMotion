// Package tasktree compares process ancestry inside a private PID namespace.
// Only the size and digest leave the worker. Host PIDs cannot be reused
// across a handoff and are never part of this receipt.
package tasktree

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
)

const MaxProcesses = 16

type Member struct {
	PID, Parent int
	Executable  [sha256.Size]byte
}

type Receipt struct {
	Count  int    `json:"count"`
	Digest string `json:"digest"`
}

func (r Receipt) Valid() bool {
	if r.Count < 2 || r.Count > MaxProcesses || len(r.Digest) != 2*sha256.Size {
		return false
	}
	b, err := hex.DecodeString(r.Digest)
	return err == nil && hex.EncodeToString(b) == r.Digest
}

func Describe(members []Member) (Receipt, error) {
	if len(members) < 2 || len(members) > MaxProcesses {
		return Receipt{}, errors.New("process count outside the qualified range")
	}
	parents := make(map[int]int, len(members))
	for _, p := range members {
		if _, found := parents[p.PID]; found || p.PID < 1 || p.Parent < 0 || (p.PID == 1) != (p.Parent == 0) || p.Executable == [sha256.Size]byte{} {
			return Receipt{}, errors.New("invalid member of restored process tree")
		}
		parents[p.PID] = p.Parent
	}
	if _, present := parents[1]; !present {
		return Receipt{}, errors.New("missing namespace init")
	}
	ordered := slices.Clone(members)
	slices.SortFunc(ordered, func(a, b Member) int { return cmp.Compare(a.PID, b.PID) })
	h := sha256.New()
	for _, p := range ordered {
		id := p.PID
		for hops := 0; id != 1; hops++ {
			parent, found := parents[id]
			if !found || hops >= len(ordered) {
				return Receipt{}, errors.New("process tree has a cycle or missing parent")
			}
			id = parent
		}
		fmt.Fprintf(h, "%d %d %x\n", p.PID, p.Parent, p.Executable)
	}
	return Receipt{Count: len(ordered), Digest: hex.EncodeToString(h.Sum(nil))}, nil
}
