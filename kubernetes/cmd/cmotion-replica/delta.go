package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

// The coordinator persists these compact receipts, never a manifest with
// thousands of private filenames. Each pass chains to the previous catalog.
type treeReceipt struct {
	Tx, Round, Root, Base string
	Entries, Size, Bytes  int
}

type delta struct {
	Current treeReceipt
	Files   catalog
	Blocks  contents
}

func (r treeReceipt) matches(list catalog) bool {
	total, err := list.validate()
	return err == nil && len(list) == r.Entries && r.Size == total && r.Bytes >= 0 && r.Bytes <= total &&
		r.Root == list.digest() && (r.Round == "initial" && r.Base == "" || r.Round != "initial" && transaction.MatchString(r.Base))
}

func (v volume) copyTree(action, tx, round, prev string, in io.Reader, out io.Writer) error {
	active := filepath.Join(v.dir, "active")
	layer := func(tag string) string { return filepath.Join(v.dir, tx+"-tree-"+tag) }
	switch action {
	case "stage":
		// Finish sampling a live source locally. Its client can then
		// resume before the frame crosses the link or is reconstructed.
		if round == "final" {
			return errors.New("final transfer requires the frozen source")
		}
		output, err := os.OpenFile(layer(round)+".frame", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		sum := sha256.New()
		err = v.copyTree("send", tx, round, prev, in, io.MultiWriter(output, sum))
		if err == nil {
			err = output.Sync()
		}
		closeErr := output.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if err = syncPath(v.dir); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "%x", sum.Sum(nil))
		return err
	case "send":
		var prior treeReceipt
		known := map[string]bool{}
		if prev != "" {
			if err := decode(in, &prior); err != nil {
				return err
			}
			var list catalog
			idx, err := os.Open(layer(prev) + ".index")
			if err != nil {
				return err
			}
			err = decode(idx, &list)
			idx.Close()
			if err != nil || prior.Tx != tx || prior.Round != prev || !prior.matches(list) {
				return errors.New("unverified source block index")
			}
			for _, e := range list {
				for _, key := range e.Parts {
					known[key] = true
				}
			}
		}
		list, blocks, err := v.scan(active)
		if err != nil {
			return err
		}
		size, err := list.validate()
		if err != nil {
			return err
		}
		r := treeReceipt{Tx: tx, Round: round, Root: list.digest(), Base: prior.Root, Entries: len(list), Size: size}
		for key, b := range blocks {
			if known[key] {
				delete(blocks, key)
			} else {
				r.Bytes += len(b)
			}
		}
		if round != "final" {
			idx, err := os.OpenFile(layer(round)+".index", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			err = json.NewEncoder(idx).Encode(list)
			if err == nil {
				err = idx.Sync()
			}
			if closeErr := idx.Close(); err != nil || closeErr != nil {
				return errors.New("source block index not durable")
			}
			if err = syncPath(v.dir); err != nil {
				return err
			}
		}
		return json.NewEncoder(out).Encode(delta{r, list, blocks})
	case "receive":
		if _, err := os.Lstat(active); !os.IsNotExist(err) {
			return errors.New("active destination")
		}
		var m delta
		if err := decodeLimit(in, &m, 2*maxTree); err != nil {
			return err
		}
		r := m.Current
		if r.Tx != tx || r.Round != round || !r.matches(m.Files) || m.Blocks == nil {
			return errors.New("invalid replica delta")
		}
		var old contents
		if prev != "" {
			list, blocks, err := v.scan(layer(prev))
			if err != nil {
				return err
			}
			if list.digest() != r.Base {
				return errors.New("replica base changed")
			}
			old = blocks
		}
		if err := m.install(v, layer(round), old); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(r)
	case "revoke", "activate", "revoked":
		var r treeReceipt
		if err := decode(in, &r); err != nil {
			return err
		}
		if round != "final" || r.Tx != tx || r.Round != round {
			return errors.New("missing final tree receipt")
		}
		switch action {
		case "revoke":
			return v.moveTree(active, layer("retired"), r)
		case "activate":
			return v.moveTree(layer("final"), active, r)
		default:
			if _, err := os.Lstat(active); !os.IsNotExist(err) {
				return errors.New("source no longer retired")
			}
			return v.verifyTree(layer("retired"), r)
		}
	}
	return errors.New("unsupported tree operation")
}

func (v volume) verifyTree(path string, r treeReceipt) error {
	list, _, err := v.scan(path)
	if err != nil {
		return err
	}
	if !r.matches(list) {
		return errors.New("replica tree does not match receipt")
	}
	return nil
}

func (v volume) moveTree(from, to string, r treeReceipt) error {
	if _, err := os.Lstat(to); !os.IsNotExist(err) {
		return errors.New("occupied replica destination")
	}
	if err := v.verifyTree(from, r); err != nil {
		return err
	}
	if err := os.Rename(from, to); err != nil {
		return err
	}
	return syncPath(v.dir)
}

func (m delta) install(v volume, destination string, base contents) error {
	if !m.Current.matches(m.Files) {
		return errors.New("invalid candidate catalog")
	}
	temp, err := os.MkdirTemp(v.dir, ".unpublished-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temp)
	root, err := os.OpenRoot(temp)
	if err != nil {
		return err
	}
	defer root.Close()
	received := 0
	for key, b := range m.Blocks {
		if len(b) == 0 || len(b) > native.BlockSize || base[key] != nil || native.Hash(b) != key {
			return errors.New("invalid changed block")
		}
		received += len(b)
	}
	if received != m.Current.Bytes {
		return errors.New("replica payload size mismatch")
	}
	used := map[string]bool{}
	var files []entry
	for _, e := range m.Files[1:] {
		if e.Directory {
			if err = root.Mkdir(e.Name, 0700); err != nil {
				return err
			}
			continue
		}
		for _, key := range e.Parts {
			if base[key] == nil {
				if m.Blocks[key] == nil {
					return errors.New("missing replica block")
				}
				used[key] = true
			}
		}
		files = append(files, e)
	}
	if len(used) != len(m.Blocks) {
		return errors.New("unreferenced replica data")
	}
	// Keep writes in the unpublished tree. Synchronize each descriptor
	// before close, with a small bound on concurrent filesystem requests.
	var group sync.WaitGroup
	var failures [8]error
	for i := range failures {
		group.Go(func() {
			for k := i; k < len(files); k += len(failures) {
				if err := m.writeEntry(root, v, files[k], base); err != nil {
					failures[i] = err
					return
				}
			}
		})
	}
	group.Wait()
	if err = errors.Join(failures[:]...); err != nil {
		return err
	}
	// Children first so creating names cannot change a restored parent mtime.
	for i := len(m.Files) - 1; i >= 0; i-- {
		e := m.Files[i]
		if e.Directory {
			if err = m.writeEntry(root, v, e, nil); err != nil {
				return err
			}
		}
	}
	return v.moveTree(temp, destination, m.Current)
}

func (m delta) writeEntry(root *os.Root, v volume, e entry, base contents) (err error) {
	var file *os.File
	if e.Directory {
		file, err = root.Open(e.Name)
	} else {
		file, err = root.OpenFile(e.Name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	if !e.Directory {
		h := sha256.New()
		out := io.MultiWriter(file, h)
		size := 0
		for _, key := range e.Parts {
			piece := base[key]
			if piece == nil {
				piece = m.Blocks[key]
			}
			if len(piece) != min(e.Size-size, native.BlockSize) || native.Hash(piece) != key {
				return errors.New("missing or corrupt replica block")
			}
			n, err := out.Write(piece)
			if err != nil {
				return err
			}
			size += n
		}
		if size != e.Size || fmt.Sprintf("%x", h.Sum(nil)) != e.Digest {
			return errors.New("file digest mismatch")
		}
	}
	if v.uid != os.Geteuid() || v.gid != os.Getegid() {
		if err = file.Chown(v.uid, v.gid); err != nil {
			return err
		}
	}
	if err = file.Chmod(e.Mode); err != nil {
		return err
	}
	ts := time.Unix(0, e.Modified)
	if err = root.Chtimes(e.Name, ts, ts); err != nil {
		return err
	}
	return file.Sync()
}
