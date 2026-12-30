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
}

func checkpointDigest(dir string, tracked bool) (string, error) {
	if !tracked {
		return digest(dir)
	}
	r, err := trackedSeal(dir, 2, false)
	return r.Digest, err
}

func trackedSeal(dir string, index int, source bool) (trackedReceipt, error) {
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
		prev, err := trackedSeal(prior, index-1, source)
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
	sum, err := flatDigest(dir, index > 0)
	if err != nil {
		return out, err
	}
	out.Digest = native.Hash([]byte(fmt.Sprintf("cmotion-criu-v1:%s:%s:%s", rounds[index], sum, out.Parent)))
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
	if _, err := trackedSeal(prior, depth-1, false); err != nil {
		return err
	}
	dst := filepath.Join(dir, "parent")
	if err := os.Mkdir(dst, 0700); err != nil {
		return err
	}
	for _, file := range []string{"inventory.img", "pagemap-1.img", "pages-1.img"} {
		if err := os.Link(filepath.Join(prior, file), filepath.Join(dst, file)); err != nil {
			return err
		}
	}
	return installParent(dst, filepath.Join(prior, "parent"), depth-1)
}
