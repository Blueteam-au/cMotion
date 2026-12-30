package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

var errLayout = errors.New("ambiguous or changed local replica layout")

// The location changes under rename. The directory inode, mount, device,
// parent and boot must remain the same. An identical copy does not suffice.
func (v volume) identity(path string) (string, error) {
	parent, err := os.OpenFile(v.dir, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return "", err
	}
	defer parent.Close()
	root, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return "", err
	}
	defer root.Close()
	p, err := parent.Stat()
	if err != nil || !p.IsDir() {
		return "", errLayout
	}
	info, err := root.Stat()
	if err != nil || !info.IsDir() {
		return "", errLayout
	}
	a, err := fileMount(parent)
	if err != nil {
		return "", err
	}
	b, err := fileMount(root)
	if err != nil || a != b {
		return "", errLayout
	}
	boot := "portable-test"
	if runtime.GOOS == "linux" {
		raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
		if err != nil {
			return "", err
		}
		boot = strings.TrimSpace(string(raw))
		if len(boot) != 36 {
			return "", errLayout
		}
	}
	dir := p.Sys().(*syscall.Stat_t)
	tree := info.Sys().(*syscall.Stat_t)
	if dir.Dev != tree.Dev || dir.Ino == tree.Ino {
		return "", errLayout
	}
	key := fmt.Sprintf("cmotion-replica-v1/%s/%s/%d/%d/%d", boot, a, dir.Dev, dir.Ino, tree.Ino)
	return native.Hash([]byte(key)), nil
}

type request struct {
	Receipt  json.RawMessage  `json:"receipt"`
	Expected *localproof.Pair `json:"expected"`
}

type paths struct {
	parent string
	prefix string
}

func (p paths) path(name string) string {
	if name == "active" {
		return filepath.Join(p.parent, name)
	}
	return filepath.Join(p.parent, p.prefix+name)
}

// Exactly one of the three names may exist, even for a retry after a
// successful rename. Lstat treats dangling links as occupied.
func (p paths) location(before, after string) (string, error) {
	found := ""
	for _, name := range []string{"active", "retired", "final"} {
		info, err := os.Lstat(p.path(name))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil || !info.IsDir() || found != "" || name != before && name != after {
			return "", errLayout
		}
		found = name
	}
	if found == "" {
		return "", errLayout
	}
	return found, nil
}

func (v volume) finalCheck(path, tx string, tree bool, raw json.RawMessage) error {
	if tree {
		var r treeReceipt
		if decode(bytes.NewReader(raw), &r) != nil || r.Tx != tx || r.Round != "final" {
			return errors.New("missing final tree receipt")
		}
		return v.verifyTree(path, r)
	}
	var r receipt
	if decode(bytes.NewReader(raw), &r) != nil || r.Tx != tx || r.Round != "final" ||
		r.Bytes < 0 || r.Bytes > r.Tree.Files[1].Size {
		return errors.New("missing final append-only receipt")
	}
	got, data, err := v.read(path)
	if err != nil {
		return err
	}
	if got != r.Tree || r.End != (localproof.AOFEnd{}) && (len(data[0]) != 0 || !r.End.Verify(data[1])) {
		return errors.New("retained local data differs from receipt")
	}
	return nil
}

// reconcile runs with the same worker lock as send, receive and rename.
// Inspect has no write path. Retire and publish need the exact observation
// from before the rename. A completed operation is verified and synced,
// never repeated. This is only safe for private, unmounted lab directories.
func (v volume) reconcile(op, tx, round string, tree bool, in io.Reader, out io.Writer) error {
	var q request
	if round != "final" || decodeLimit(in, &q, 64<<10) != nil || len(q.Receipt) == 0 {
		return errors.New("expected a final local publication request")
	}
	before, after := "active", "retired"
	if op == "inspect-target" || op == "publish" {
		before, after = "final", "active"
	}
	change := op == "retire" || op == "publish"
	if change != (q.Expected != nil) {
		return errors.New("unexpected or missing local publication guard")
	}
	p := paths{v.dir, tx + "-"}
	if tree {
		p.prefix += "tree-"
	}
	location, err := p.location(before, after)
	if err != nil {
		return err
	}
	path := p.path(location)
	id, err := v.identity(path)
	if err != nil {
		return err
	}
	observed := localproof.Observation{Identity: id, Receipt: localproof.Digest(q.Receipt), Location: before}
	switch op {
	case "retire":
		if !q.Expected.Initial(observed.Receipt) || observed != q.Expected.Source {
			return errLayout
		}
	case "publish":
		if q.Expected.Source.Location != "retired" || observed != q.Expected.Target ||
			!q.Expected.At("active", "final").Initial(observed.Receipt) {
			return errLayout
		}
	}
	if err = v.finalCheck(path, tx, tree, q.Receipt); err != nil {
		return err
	}
	if got, err := v.identity(path); err != nil || got != id {
		return errLayout
	}
	if got, err := p.location(before, after); err != nil || got != location {
		return errLayout
	}
	if change {
		if location == before {
			if err = os.Rename(path, p.path(after)); err != nil {
				return err
			}
		}
		if err = syncPath(v.dir); err != nil {
			return err
		}
		if got, err := p.location(before, after); err != nil || got != after {
			return errLayout
		}
		if got, err := v.identity(p.path(after)); err != nil || got != id {
			return errLayout
		}
		location = after
	}
	observed.Location = location
	return json.NewEncoder(out).Encode(observed)
}
