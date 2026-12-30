package main

import (
	"encoding/json"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
)

// The test server keeps one advisory lock and a random session setting
// while connections for individual writes come and go. The physical file
// inventory must agree before the adapter can start the new process tree.
func (s state) initialDatabase() bool {
	a, b := s.TreeProbeBefore, s.TreeProbeAfter
	if s.FrozenDatabase != "" || s.AttachedDatabase != "" || s.Before.BackendPID != 0 || s.Before.PostmasterUS != 0 {
		return false
	}
	if s.Source.Container != "postgres" {
		return a == (progress{}) && b == (progress{})
	}
	attached := s.App == "store" && s.Kind == "StatefulSet" && s.Storage == "csi"
	replicated := s.App == "solo" && s.Kind == "Pod" && s.Storage == "local"
	return (attached || replicated) &&
		s.SourceRuntime.Tree.Count == 7 && s.SourceRuntime.Tree.Valid() &&
		a.Count > 0 && b.Count == a.Count+1 && token.MatchString(a.Chain) && token.MatchString(b.Chain) &&
		a.Chain != b.Chain && token.MatchString(a.DatabaseToken) && a.DatabaseToken == b.DatabaseToken
}

type diskCopy struct {
	digest  string
	Receipt struct {
		Tx, Round, Root, Base string
		Entries, Size, Bytes  int
	}
}

// Bind the worker's complete serialized receipt, including the Redis AOF
// manifest, while keeping file-specific details out of the decision API.
func (d *diskCopy) UnmarshalJSON(raw []byte) error {
	var item struct{ Receipt json.RawMessage }
	if err := json.Unmarshal(raw, &item); err != nil {
		return err
	}
	d.digest = localproof.Digest(item.Receipt)
	return json.Unmarshal(item.Receipt, &d.Receipt)
}

func (s state) localReceipt(index int) bool {
	d := s.DiskCopies[index].Receipt
	if d.Tx != s.Tx || d.Round != s.Rounds[index].Layer {
		return false
	}
	if s.Source.Container != "postgres" {
		return d.Root == "" && d.Base == ""
	}
	base := ""
	if index > 0 {
		base = s.DiskCopies[index-1].Receipt.Root
	}
	return txID.MatchString(d.Root) && d.Base == base && d.Entries >= 2 && d.Entries <= 4096 &&
		d.Size > 0 && d.Size <= 64<<20 && d.Bytes >= 0 && d.Bytes <= d.Size && (index > 0 || d.Bytes > 0)
}

func (s state) checkDatabase(n state) bool {
	if n.TreeProbeBefore != s.TreeProbeBefore || n.TreeProbeAfter != s.TreeProbeAfter {
		return false
	}
	if s.Source.Container != "postgres" {
		return n.FrozenDatabase == "" && n.AttachedDatabase == "" && n.Held.DatabaseToken == "" &&
			n.Resumed.DatabaseToken == "" && n.Before.BackendPID == 0 && n.Before.PostmasterUS == 0
	}
	id := s.TreeProbeAfter.DatabaseToken
	if n.Phase == "Frozen" {
		if s.FrozenDatabase != "" || !txID.MatchString(n.FrozenDatabase) {
			return false
		}
	} else if n.FrozenDatabase != s.FrozenDatabase {
		return false
	}
	if n.Phase == "Restoring" {
		if s.AttachedDatabase != "" || n.AttachedDatabase != n.FrozenDatabase || !txID.MatchString(n.AttachedDatabase) {
			return false
		}
	} else if n.AttachedDatabase != s.AttachedDatabase {
		return false
	}
	switch n.Phase {
	case "Holding":
		return n.Held.DatabaseToken == id && n.Held.Count >= s.TreeProbeAfter.Count
	case "Freezing":
		w := n.Before
		return w.RunID == id && w.AppPID > 1 && w.BackendPID > 1 && w.BackendPID != int64(w.AppPID) &&
			w.PostmasterUS > 0 && w.FD == 9 && w.Offset == 3
	case "Commit":
		return n.Before.RunID == id && n.After == n.Before && n.AttachedDatabase != "" && n.AttachedDatabase == n.FrozenDatabase
	case "Activated", "RolledBack", "Committed":
		return n.Resumed.DatabaseToken == id && n.Before.RunID == id && n.After == n.Before
	}
	return true
}
