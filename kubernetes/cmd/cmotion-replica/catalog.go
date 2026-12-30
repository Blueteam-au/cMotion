package main

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"syscall"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

// A catalog describes a private directory of regular files with a single
// known owner. Only the frozen final pass may be activated. Live passes are
// disposable block inventories, never application-consistent snapshots.
const (
	maxEntries = 4096
	maxTree    = 64 << 20
	maxDepth   = 16
)

type entry struct {
	Name      string
	Directory bool
	Mode      os.FileMode
	Modified  int64
	Size      int
	Digest    string
	Parts     []string
}

type catalog []entry
type contents map[string][]byte

func (list catalog) digest() string {
	data, _ := json.Marshal(list)
	return native.Hash(data)
}

func (list catalog) validate() (int, error) {
	if len(list) < 2 || len(list) > maxEntries || list[0].Name != "." || !list[0].Directory {
		return 0, errors.New("missing root or unsupported replica size")
	}
	total := 0
	seen := make(map[string]bool)
	for i, e := range list {
		if !fs.ValidPath(e.Name) || len(e.Name) > 1024 ||
			strings.ContainsAny(e.Name, "\x00\r\n\\") || strings.Count(e.Name, "/") >= maxDepth ||
			e.Mode != e.Mode.Perm() || e.Mode&0022 != 0 || e.Mode&0400 == 0 || e.Modified <= 0 {
			return 0, errors.New("unsupported replica metadata")
		}
		if _, duplicate := seen[e.Name]; duplicate || i != 0 && !seen[path.Dir(e.Name)] {
			return 0, errors.New("duplicate entry or missing parent directory")
		}
		seen[e.Name] = e.Directory
		if e.Directory {
			if e.Size != 0 || e.Digest != "" || len(e.Parts) != 0 || e.Mode&0100 == 0 {
				return 0, errors.New("invalid replicated directory")
			}
			continue
		}
		if e.Size < 0 || e.Size > maxTree-total || !transaction.MatchString(e.Digest) ||
			len(e.Parts) != (e.Size+native.BlockSize-1)/native.BlockSize {
			return 0, errors.New("invalid replicated file")
		}
		for _, hash := range e.Parts {
			if !transaction.MatchString(hash) {
				return 0, errors.New("invalid replica block identifier")
			}
		}
		total += e.Size
	}
	if total == 0 {
		return 0, errors.New("empty storage capture")
	}
	return total, nil
}

func (v volume) scan(path string) (catalog, contents, error) {
	info, err := v.check(path, true)
	if err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	var list catalog
	data := contents{}
	budget := int64(maxTree)
	mount := ""
	var visit func(string, int) error
	visit = func(name string, depth int) error {
		if depth > maxDepth || len(list) >= maxEntries || len(name) > 1024 || !fs.ValidPath(name) {
			return errors.New("replica traversal limit exceeded")
		}
		fi, err := root.Lstat(name)
		if err != nil {
			return err
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok || int(st.Uid) != v.uid || int(st.Gid) != v.gid || st.Dev != info.Sys().(*syscall.Stat_t).Dev ||
			(!fi.IsDir() && (!fi.Mode().IsRegular() || st.Nlink != 1 || fi.Size() < 0 || fi.Size() > budget)) ||
			fi.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 || name == "." && !os.SameFile(fi, info) {
			return errors.New("unsupported tree owner, type, mount, link or size")
		}
		f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		before, err := f.Stat()
		if err != nil || !os.SameFile(fi, before) {
			return errors.New("replica file changed before capture")
		}
		current, err := fileMount(f)
		if err != nil {
			return err
		}
		if name == "." {
			mount = current
		} else if current != mount {
			return errors.New("nested mount in local volume")
		}
		e := entry{Name: name, Directory: fi.IsDir(), Mode: fi.Mode().Perm(), Modified: fi.ModTime().UnixNano()}
		if fi.IsDir() {
			list = append(list, e)
			children, err := f.ReadDir(maxEntries - len(list) + 1)
			if err != nil && err != io.EOF || len(children) > maxEntries-len(list) {
				return errors.New("directory scan incomplete or over limit")
			}
			names := make([]string, len(children))
			for i, c := range children {
				names[i] = c.Name()
			}
			slices.Sort(names)
			for _, child := range names {
				if name != "." {
					child = name + "/" + child
				}
				if err = visit(child, depth+1); err != nil {
					return err
				}
			}
		} else {
			body, err := io.ReadAll(io.LimitReader(f, fi.Size()+1))
			if err != nil || int64(len(body)) != fi.Size() {
				return errors.New("incomplete tree file")
			}
			budget -= fi.Size()
			e.Digest = native.Hash(body)
			e.Size = len(body)
			for key, block := range native.Blocks(body) {
				e.Parts = append(e.Parts, key)
				data[key] = block
			}
			list = append(list, e)
		}
		after, err := root.Lstat(name)
		if err != nil || !os.SameFile(fi, after) || after.Size() != fi.Size() || fi.Mode() != after.Mode() ||
			!fi.ModTime().Equal(after.ModTime()) {
			return errors.New("replica tree changed during capture")
		}
		return nil
	}
	if err = visit(".", 0); err != nil {
		return nil, nil, err
	}
	if _, err = list.validate(); err != nil {
		return nil, nil, err
	}
	return list, data, nil
}
