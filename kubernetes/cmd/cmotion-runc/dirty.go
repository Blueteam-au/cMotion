package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

// The lab uses exactly two pre-dumps before the final stopped checkpoint.
// runc creates a relative parent symlink on the source. Never transport
// or follow it. The receiver builds actual nested parent directories from
// its own sealed images. Moving the final directory preserves the chain.
var rounds = [...]string{"initial", "delta", "final"}
var errChain = errors.New("invalid CRIU pre-dump ancestry or image set")

type trackedReceipt struct {
	receipt
	Method    string `json:"method"`
	Parent    string `json:"parentDigest"`
	PageBytes int64  `json:"pageBytes"`
	FSVerity  bool   `json:"fsVerity,omitempty"`
	Packed    bool   `json:"packed,omitempty"`
	Primed    bool   `json:"primed,omitempty"`
}

func (t ticket) checkpointDigest(dir string) (string, error) {
	if !t.DirtyPages {
		return digest(dir)
	}
	r, err := trackedSeal(dir, 2, false, t.PageBlocks)
	return r.Digest, err
}

func trackedSeal(dir string, index int, source, pageBlocks bool) (trackedReceipt, error) {
	var out trackedReceipt
	if index < 0 || index >= len(rounds) {
		return out, errChain
	}
	fi, err := os.Lstat(dir)
	if err != nil || !fi.IsDir() {
		return out, errChain
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out, err
	}
	prior := filepath.Join(dir, "parent")
	if index > 0 {
		if source {
			target, err := os.Readlink(prior)
			if err != nil || target != "../"+rounds[index-1] {
				return out, errChain
			}
			prior = filepath.Join(filepath.Dir(dir), rounds[index-1])
		}
		prev, err := trackedSeal(prior, index-1, source, pageBlocks)
		if err != nil {
			return out, err
		}
		out.Parent = prev.Digest
	} else if !absent(prior) {
		return out, errChain
	}
	out.Method = "pre-dump"
	if index == 2 {
		out.Method = "incremental"
	}
	var pages, pagemap, tree, fds bool
	for _, entry := range entries {
		name := entry.Name()
		if name == "parent" && index > 0 {
			continue
		}
		fi, err := entry.Info()
		if err != nil || !fi.Mode().IsRegular() {
			return out, errChain
		}
		switch name {
		case "pages-1.img":
			pages = fi.Size() > 0 && fi.Size()%int64(os.Getpagesize()) == 0
			out.PageBytes = fi.Size()
			if pageBlocks && index > 0 && out.PageBytes > native.MaxImage {
				return out, errChain
			}
		case "pagemap-1.img":
			pagemap = fi.Size() > 0
		case "inventory.img":
		default:
			if index != 2 {
				return out, errChain
			}
			tree = tree || name == "pstree.img" && fi.Size() > 0
			fds = fds || name == "descriptors.json" && fi.Size() > 0
		}
	}
	if !pages || !pagemap || index == 2 && (!tree || !fds) {
		return out, errChain
	}
	sum, err := flatDigest(dir, index > 0, pageBlocks)
	if err != nil {
		return out, err
	}
	format := "cmotion-criu-v1"
	if pageBlocks {
		format = "cmotion-criu-pages-v2"
	}
	out.Digest = native.Hash([]byte(fmt.Sprintf("%s:%s:%s:%s", format, rounds[index], sum, out.Parent)))
	return out, nil
}

// Every parent is private to this transfer. Link the validated regular
// files in the same tmpfs. No arbitrary names or paths arrive on the wire.
func installParent(dir, prior string, depth int) error {
	if depth == 0 {
		return nil
	}
	if depth < 0 || depth > 2 {
		return errChain
	}
	// Only link the fixed files from a real directory at this depth.
	// The receiver calls trackedSeal on the assembled tree before the
	// atomic rename, checking every linked byte against the sender's
	// chain. Rehashing every ancestor at each depth adds quadratic work.
	if fi, err := os.Lstat(prior); err != nil || !fi.IsDir() {
		return errChain
	}
	entries, err := os.ReadDir(prior)
	// Three files, plus a parent directory for the delta.
	if err != nil || len(entries) != 2+depth {
		return errChain
	}
	dst := filepath.Join(dir, "parent")
	if err := os.Mkdir(dst, 0700); err != nil {
		return err
	}
	for _, file := range []string{"inventory.img", "pagemap-1.img", "pages-1.img"} {
		path := filepath.Join(prior, file)
		if fi, err := os.Lstat(path); err != nil || !fi.Mode().IsRegular() {
			return errChain
		}
		if err := os.Link(path, filepath.Join(dst, file)); err != nil {
			return err
		}
	}
	return installParent(dst, filepath.Join(prior, "parent"), depth-1)
}
