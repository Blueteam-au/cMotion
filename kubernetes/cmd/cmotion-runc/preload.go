//go:build cmotion_pair

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
)

// Staging never creates an inventory or a runnable checkpoint. The only
// material the service worker can use early is the immutable initial image.
// runc needs to know which pipes to inherit before starting that worker.
func preparePreload(base, id string, t ticket) error {
	if t.Preload == nil || t.validate(t.Target) != nil || !idPattern.MatchString(id) {
		return errFill
	}
	initial := filepath.Join(base, "staging", t.Transfer, "initial")
	parent, err := trackedSeal(initial, 0, false, true)
	if err != nil || parent.Digest != t.Preload.Parent {
		return errFill
	}
	if _, err = immutableSize(filepath.Join(initial, "pages-1.img")); err != nil {
		return errFill
	}
	dir := filepath.Join(base, t.Target.UID, "preload")
	if err = os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for _, name := range []string{"pages-1.img", "pagemap-1.img"} {
		if err = os.Link(filepath.Join(initial, name), filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	if err = os.WriteFile(filepath.Join(dir, "descriptors.json"), t.Preload.descriptors(), 0600); err != nil {
		return err
	}
	for key, value := range map[string]string{
		"CMOTION_PRELOAD_UID": t.Target.UID,
		"CMOTION_PRELOAD_ID":  id,
		"CMOTION_PRELOAD_TX":  t.Transfer,
	} {
		if err = os.Setenv(key, value); err != nil {
			return err
		}
	}
	return nil
}

func (p preloadRequest) descriptors() []byte {
	raw, _ := json.Marshal([3]string{"/dev/null", p.Stdout, p.Stderr})
	return raw
}

// A single-use receipt reports physical preparation, never permission
// to start. Its count may be larger than the part surviving both deltas.
type preloadReady struct {
	UID    string `json:"uid"`
	ID     string `json:"id"`
	Tx     string `json:"tx"`
	Binary string `json:"binary"`
	Parent string `json:"parent"`
	Bytes  int64  `json:"bytes"`
}

func preloadReceipt(id string, t ticket, n int64) preloadReady {
	return preloadReady{t.Target.UID, id, t.Transfer, t.ParallelCRIU, t.Preload.Parent, n}
}

func checkPreloadReady(d, id string, t ticket) (int64, error) {
	var p preloadReady
	raw, err := os.ReadFile(filepath.Join(d, "claimed", "preload.json"))
	if err != nil || t.Preload == nil || len(raw) > 1024 || json.Unmarshal(raw, &p) != nil ||
		p != preloadReceipt(id, t, p.Bytes) || !validStaged(d, p.Bytes) {
		return 0, errFill
	}
	return p.Bytes, nil
}

func validStaged(d string, n int64) bool {
	size, err := immutableSize(filepath.Join(d, "preload", "pages-1.img"))
	return err == nil && n >= 128<<20 && n%4096 == 0 && n <= size
}

func recordPreload(d, id string, t ticket, n int64) error {
	if t.Preload == nil || !validStaged(d, n) || !absent(filepath.Join(d, "cancel")) ||
		!absent(filepath.Join(d, "release.json")) || !absent(filepath.Join(d, "images")) || !absent(filepath.Join(d, "digest")) {
		return errFill
	}
	claim := filepath.Join(d, "claimed")
	actual, err := os.ReadFile(filepath.Join(claim, "id"))
	if err != nil || string(actual) != id {
		return errFill
	}
	f, err := os.OpenFile(filepath.Join(claim, "preload.tmp"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(preloadReceipt(id, t, n))
	if closeErr := f.Close(); err != nil || closeErr != nil {
		return errFill
	}
	return os.Link(f.Name(), filepath.Join(claim, "preload.json"))
}

// Recheck the exact pipes runc has already inherited and the linked file
// from which the service worker populated its private mapping.
func checkPreloadedImage(d string, t ticket) error {
	if t.Preload == nil {
		return errFill
	}
	want := t.Preload.descriptors()
	for _, name := range []string{"preload", "images"} {
		raw, err := os.ReadFile(filepath.Join(d, name, "descriptors.json"))
		if err != nil || !bytes.Equal(raw, want) {
			return errFill
		}
	}
	parent := filepath.Join(d, "images", "parent", "parent")
	p, err := trackedSeal(parent, 0, false, true)
	if err != nil || p.Digest != t.Preload.Parent {
		return errFill
	}
	first, err := os.Lstat(filepath.Join(d, "preload", "pages-1.img"))
	if err != nil || !first.Mode().IsRegular() {
		return errFill
	}
	final, err := os.Lstat(filepath.Join(parent, "pages-1.img"))
	if err != nil || !os.SameFile(first, final) {
		return errFill
	}
	return nil
}

// Called once by the private CRIU service worker before it opens any
// final image. The worker stays a child of runc. Failure, cancellation
// or expiry leaves no grant and cannot start a process.
func awaitPreload(uid, id, tx, count string) error {
	n, err := strconv.ParseInt(count, 10, 64)
	if err != nil || strconv.FormatInt(n, 10) != count || !parallelSupported ||
		!uidPattern.MatchString(uid) || !idPattern.MatchString(id) || !idPattern.MatchString(tx) {
		return errFill
	}
	s, err := loadSpec(id)
	if err != nil || s.kind != "container" || s.uid != uid || s.group != nil || s.annotations["org.criu.config"] != s.conf() {
		return errFill
	}
	t, err := s.ticket()
	if err != nil || t.Transfer != tx || t.Preload == nil {
		return errFill
	}
	actual, err := s.fingerprint(id)
	if err != nil || t.validate(actual) != nil {
		return errFill
	}
	if err = recordPreload(s.dir(), id, t, n); err != nil {
		return err
	}
	if err = s.awaitImage(id, t); err != nil {
		return err
	}
	if err = checkPreloadedImage(s.dir(), t); err != nil {
		return err
	}
	return checkRelease(s.dir(), uid, id, tx)
}
