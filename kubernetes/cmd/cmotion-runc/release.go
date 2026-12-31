package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// release binds the final verified transfer to the exact blocked OCI create.
// Only the controller with a durable Restoring decision can request this.
// The shim remains the only caller of runc restore and start.
type release struct {
	UID    string `json:"uid"`
	ID     string `json:"id"`
	Tx     string `json:"tx"`
	Digest string `json:"digest"`
}

type installation struct {
	Proof   release     `json:"proof"`
	Runtime observation `json:"runtime"`
}

var errRelease = errors.New("unqualified, incomplete or repeated checkpoint release")

func (r release) valid() bool {
	return uidPattern.MatchString(r.UID) && idPattern.MatchString(r.ID) &&
		idPattern.MatchString(r.Tx) && idPattern.MatchString(r.Digest)
}

func absent(path string) bool {
	_, err := os.Lstat(path)
	return errors.Is(err, os.ErrNotExist)
}

func checkRelease(dir, uid, id, tx string) error {
	raw, err := os.ReadFile(filepath.Join(dir, "release.json"))
	if err != nil {
		return err
	}
	var proof release
	if json.Unmarshal(raw, &proof) != nil || !proof.valid() || proof.UID != uid || proof.ID != id || proof.Tx != tx {
		return errRelease
	}
	seal, err := os.ReadFile(filepath.Join(dir, "digest"))
	if err != nil || string(seal) != proof.Digest || !absent(filepath.Join(dir, "cancel")) {
		return errRelease
	}
	return nil
}

// The operator provisions a private tmpfs. Consume the permit with O_EXCL
// before moving the image. A lost response must never trigger another grant.
func (r release) install(base string, t ticket) error {
	if !r.valid() || t.Transfer != r.Tx || t.Target.UID != r.UID || t.validate(t.Target) != nil {
		return errRelease
	}
	d := filepath.Join(base, r.UID)
	stage := filepath.Join(base, "staging", r.Tx)
	image := filepath.Join(stage, "final")
	for _, path := range []string{d, filepath.Join(d, "claimed"), filepath.Join(base, "staging"), stage, image} {
		info, err := os.Lstat(path)
		if err != nil || !info.IsDir() {
			return errRelease
		}
	}
	cid, err := os.ReadFile(filepath.Join(d, "claimed", "id"))
	if err != nil || string(cid) != r.ID {
		return errRelease
	}
	if t.Preload != nil {
		if _, err := checkPreloadReady(d, r.ID, t); err != nil {
			return errRelease
		}
	}
	for _, entry := range []string{"started", "cancel", "images", "digest", "digest.tmp", "release.json"} {
		if !absent(filepath.Join(d, entry)) {
			return errRelease
		}
	}
	if sum, err := t.checkpointDigest(image); err != nil || sum != r.Digest {
		return errRelease
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(d, "release.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(raw)
	if err = file.Close(); err != nil || writeErr != nil {
		return errRelease
	}
	if err = os.Rename(image, filepath.Join(d, "images")); err != nil {
		return err
	}
	tmp := filepath.Join(d, "digest.tmp")
	if err = os.WriteFile(tmp, []byte(r.Digest), 0600); err != nil {
		return err
	}
	if !absent(filepath.Join(d, "cancel")) {
		return errRelease
	}
	return os.Rename(tmp, filepath.Join(d, "digest"))
}

func (r release) installAndObserve() (installation, error) {
	var out installation
	if !r.valid() {
		return out, errRelease
	}
	s, err := loadSpec(r.ID)
	if err != nil || s.kind != "container" || s.uid != r.UID || s.group != nil {
		return out, errRelease
	}
	t, err := s.ticket()
	if err != nil {
		return out, err
	}
	actual, err := s.fingerprint(r.ID)
	if err != nil || t.validate(actual) != nil {
		return out, errRelease
	}
	if err = r.install(state, t); err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// The start marker precedes SIGCONT. Require independent CRI and
	// kernel evidence before querying the running application.
	for {
		if !absent(filepath.Join(s.dir(), "cancel")) {
			return out, errRelease
		}
		started, err := os.Lstat(filepath.Join(s.dir(), "started"))
		if err == nil && started.IsDir() {
			if err = checkRelease(s.dir(), s.uid, r.ID, r.Tx); err != nil {
				return out, err
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return out, errRelease
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	mode := "running"
	if t.DirectCRI {
		mode = "cri-running"
	}
	out.Runtime, err = observeContainer(r.UID, r.ID, mode, true)
	if err != nil || out.Runtime.Image != t.Target.Image || out.Runtime.Sandbox != s.sandbox || out.Runtime.QoS != t.Target.QoS || out.Runtime.SystemdCgroup != t.Target.SystemdCgroup {
		return installation{}, errRelease
	}
	out.Proof = r
	return out, nil
}
