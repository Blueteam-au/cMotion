// Command cmotion-replica copies a qualified local volume in the isolated
// two-worker lab. It has no daemon, network listener or user-supplied paths.
// Only a complete verified final receipt can move a local directory into
// or out of the path that the worker's static PV exposes to kubelet.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

const (
	base    = "/var/lib/cmotion-replica"
	maxSize = 24 << 20
)

var transaction = regexp.MustCompile("^[a-f0-9]{64}$")
var names = []string{"appendonly.aof.1.base.aof", "appendonly.aof.1.incr.aof", "appendonly.aof.manifest"}

type file struct {
	Size     int
	Digest   string
	Mode     os.FileMode
	Modified int64
}

type manifest struct {
	Root, Directory os.FileMode
	Files           [3]file
}

type receipt struct {
	End       localproof.AOFEnd `json:",omitzero"`
	Tx, Round string
	Tree      manifest
	Bytes     int
}

type frame struct {
	Current  receipt
	Previous *receipt
	Tails    [3][]byte
}

type volume struct {
	dir      string
	uid, gid int
}

func main() {
	if runtime.GOOS != "linux" || len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "expected action, transaction ID and round")
		os.Exit(2)
	}
	v := volume{base, 999, 999}
	if strings.HasPrefix(os.Args[1], "tree-") {
		v.uid, v.gid = 70, 70
	}
	if err := v.run(os.Args[1], os.Args[2], os.Args[3], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func (v volume) check(path string, directory bool) (os.FileInfo, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || int(st.Uid) != v.uid || int(st.Gid) != v.gid ||
		fi.IsDir() != directory || !directory && (!fi.Mode().IsRegular() || st.Nlink != 1) ||
		fi.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 || fi.Mode().Perm()&0022 != 0 {
		return nil, errors.New("unsupported file owner, link, type or permissions")
	}
	if err := metadata(path); err != nil {
		return nil, err
	}
	return fi, nil
}

func only(dir string, want []string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) != len(want) {
		return errors.New("unexpected volume contents")
	}
	for i, e := range entries {
		if e.Name() != want[i] {
			return errors.New("unsupported file or Redis rewrite in progress")
		}
	}
	return nil
}

func (v volume) read(root string) (manifest, [3][]byte, error) {
	return v.readExtent(root, 0)
}

// Only live, unpublished copies can stop at an acknowledged byte offset.
// The final pass and all readbacks still require a stable complete tree.
func (v volume) readExtent(root string, end int) (tree manifest, data [3][]byte, err error) {
	fi, err := v.check(root, true)
	if err != nil {
		return
	}
	tree.Root = fi.Mode().Perm()
	if err = only(root, []string{"appendonlydir"}); err != nil {
		return
	}
	dir := filepath.Join(root, "appendonlydir")
	if fi, err = v.check(dir, true); err != nil {
		return
	}
	tree.Directory = fi.Mode().Perm()
	if err = only(dir, names); err != nil {
		return
	}
	left := int64(maxSize)
	for i, name := range names {
		path := filepath.Join(dir, name)
		if fi, err = v.check(path, false); err != nil {
			return
		}
		if fi.Size() > left {
			err = errors.New("volume exceeds test limit")
			return
		}
		var f *os.File
		if f, err = os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0); err != nil {
			return
		}
		prefix := i == 1 && end > 0
		size, limit := fi.Size(), fi.Size()+1
		if prefix {
			size, limit = int64(end), int64(end)
		}
		data[i], err = io.ReadAll(io.LimitReader(f, limit))
		observed, statErr := f.Stat()
		closeErr := f.Close()
		if err != nil || statErr != nil || closeErr != nil || !os.SameFile(fi, observed) || size != int64(len(data[i])) ||
			fi.Mode() != observed.Mode() || fi.Size() < size || observed.Size() < fi.Size() || observed.Size() > left ||
			!prefix && (fi.Size() != observed.Size() || !fi.ModTime().Equal(observed.ModTime())) {
			err = errors.New("local volume changed while reading")
			return
		}
		tree.Files[i] = file{len(data[i]), native.Hash(data[i]), fi.Mode().Perm(), fi.ModTime().UnixNano()}
		left -= fi.Size()
	}
	if err = only(dir, names); err != nil {
		return
	}
	err = only(root, []string{"appendonlydir"})
	return
}

func syncPath(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func setOwner(path string, v volume, mode os.FileMode) error {
	if mode != mode.Perm() || mode&0022 != 0 || mode&0400 == 0 {
		return errors.New("invalid volume mode")
	}
	if v.uid != os.Geteuid() || v.gid != os.Getegid() {
		if err := os.Chown(path, v.uid, v.gid); err != nil {
			return err
		}
	}
	return os.Chmod(path, mode)
}

// Rebuild a fresh, unpublished tree. Never modify a prior receipt or a
// mounted destination. Partial writes remain inaccessible under a private path.
func (v volume) install(target string, tree manifest, data [3][]byte) error {
	temp, err := os.MkdirTemp(v.dir, ".receive-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temp)
	dir := filepath.Join(temp, "appendonlydir")
	if err = os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for i, name := range names {
		path, f := filepath.Join(dir, name), tree.Files[i]
		if len(data[i]) != f.Size || native.Hash(data[i]) != f.Digest {
			return errors.New("bad replicated file digest")
		}
		if err = os.WriteFile(path, data[i], 0600); err != nil {
			return err
		}
		stamp := time.Unix(0, f.Modified)
		if err = os.Chtimes(path, stamp, stamp); err != nil {
			return err
		}
		if err = setOwner(path, v, f.Mode); err != nil {
			return err
		}
		if err = syncPath(path); err != nil {
			return err
		}
	}
	if err = setOwner(dir, v, tree.Directory); err != nil {
		return err
	}
	if err = setOwner(temp, v, tree.Root); err != nil {
		return err
	}
	if err = syncPath(dir); err != nil {
		return err
	}
	if err = syncPath(temp); err != nil {
		return err
	}
	return v.rename(temp, target, tree)
}

func (v volume) rename(src, dst string, want manifest) error {
	if _, err := os.Lstat(dst); !os.IsNotExist(err) {
		return errors.New("replica destination already exists or is inaccessible")
	}
	got, _, err := v.read(src)
	if err != nil {
		return err
	}
	if got != want {
		return errors.New("local volume readback mismatch")
	}
	if err = os.Rename(src, dst); err != nil {
		return err
	}
	return syncPath(v.dir)
}

func decode(r io.Reader, dst any) error {
	return decodeLimit(r, dst, 2*maxSize)
}

func decodeLimit(r io.Reader, dst any, limit int64) error {
	limited := io.LimitedReader{R: r, N: limit}
	d := json.NewDecoder(&limited)
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF || limited.N == 0 {
		return errors.New("unexpected replica data")
	}
	return nil
}

func (v volume) run(op, tx, round string, in io.Reader, out io.Writer) error {
	prev, ok := map[string]string{"initial": "", "delta": "initial", "final": "delta"}[round]
	if !ok || !transaction.MatchString(tx) {
		return errors.New("invalid transaction or copy round")
	}
	d, err := os.OpenFile(v.dir, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return err
	}
	defer d.Close()
	st, err := d.Stat()
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0700 || int(st.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
		return errors.New("expected a private replica directory")
	}
	if err := syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	action, tree := strings.CutPrefix(op, "tree-")
	switch action {
	case "identify":
		if round != "initial" {
			return errors.New("expected initial identity check")
		}
		active := filepath.Join(v.dir, "active")
		if _, err := v.check(active, true); err != nil {
			return err
		}
		key, err := v.identity(active)
		if err != nil {
			return err
		}
		_, err = io.WriteString(out, key)
		return err
	case "inspect-source", "inspect-target", "retire", "publish":
		return v.reconcile(action, tx, round, tree, in, out)
	}
	if tree {
		return v.copyTree(action, tx, round, prev, in, out)
	}
	active := filepath.Join(v.dir, "active")
	layer := func(label string) string { return filepath.Join(v.dir, tx+"-"+label) }
	var m frame
	switch op {
	case "send", "send-live":
		var end localproof.AOFEnd
		extent := 0
		if op == "send-live" {
			var request struct {
				End      localproof.AOFEnd
				Previous *receipt
			}
			if decode(in, &request) != nil || request.End.Size() == 0 || (request.Previous == nil) != (prev == "") {
				return errors.New("missing acknowledged AOF prefix")
			}
			end, m.Previous = request.End, request.Previous
			if round != "final" {
				extent = end.Size()
			}
		}
		tree, data, err := v.readExtent(active, extent)
		if err != nil {
			return err
		}
		m.Current = receipt{End: end, Tx: tx, Round: round, Tree: tree}
		if prev != "" {
			if op == "send" {
				if err = decode(in, &m.Previous); err != nil {
					return err
				}
			}
			if m.Previous == nil || m.Previous.Tx != tx || m.Previous.Round != prev {
				return errors.New("missing prior receipt")
			}
		}
		if !m.validLog(data) {
			return errors.New("AOF does not match acknowledged writes")
		}
		for i, b := range data {
			if prev != "" {
				old := m.Previous.Tree.Files[i]
				if old.Size < 0 || len(b) < old.Size || old.Digest != native.Hash(b[:old.Size]) || old.Mode != tree.Files[i].Mode ||
					i != 1 && old.Size != len(b) {
					return errors.New("non-append change to local volume")
				}
				b = b[old.Size:]
			}
			m.Tails[i] = b
			m.Current.Bytes += len(b)
		}
		return json.NewEncoder(out).Encode(m)
	case "receive":
		if err := decode(in, &m); err != nil {
			return err
		}
		if m.Current.Tx != tx || m.Current.Round != round || (prev == "") != (m.Previous == nil) {
			return errors.New("wrong replica transaction or layer")
		}
		if _, err := os.Lstat(active); !os.IsNotExist(err) {
			return errors.New("replica worker is active or inaccessible")
		}
		var data [3][]byte
		if prev != "" {
			old, files, err := v.read(layer(prev))
			if err != nil {
				return err
			}
			if old != m.Previous.Tree || m.Previous.Tx != tx || m.Previous.Round != prev {
				return errors.New("base volume changed")
			}
			data = files
		}
		var total, sent int
		for i, b := range m.Tails {
			total += len(data[i]) + len(b)
			sent += len(b)
			if total > maxSize || prev != "" && i != 1 && len(b) != 0 {
				return errors.New("unexpected delta")
			}
			data[i] = append(data[i], b...)
		}
		if sent != m.Current.Bytes || !m.validLog(data) {
			return errors.New("invalid transfer length")
		}
		if err := v.install(layer(round), m.Current.Tree, data); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(m.Current)
	}
	return errors.New("invalid operation")
}

// A live sequence cannot switch to an ordinary frame, or vice versa.
// Re-verify both the old boundary and the new one at each endpoint.
func (m frame) validLog(data [3][]byte) bool {
	empty := localproof.AOFEnd{}
	previous := empty
	if m.Previous != nil {
		previous = m.Previous.End
	}
	end := m.Current.End
	if end == empty {
		return previous == empty
	}
	if len(data[0]) != 0 || !end.Verify(data[1]) {
		return false
	}
	if m.Previous == nil {
		return true
	}
	n := previous.Size()
	return end.Seed == previous.Seed && n > 0 && n < len(data[1]) && n == m.Previous.Tree.Files[1].Size && previous.Verify(data[1][:n])
}
