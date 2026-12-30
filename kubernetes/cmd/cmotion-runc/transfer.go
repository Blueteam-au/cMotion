package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

var pipe = regexp.MustCompile(`^pipe:\[[0-9]+\]$`)

type receipt struct {
	Bytes  int64  `json:"bytes"`
	Digest string `json:"digest"`
}

func transfer(op, tx, round string, in io.Reader, out io.Writer) error {
	if !idPattern.MatchString(tx) {
		return errors.New("invalid transfer ID")
	}
	return layer(filepath.Join(state, "staging", tx), op, round, in, out)
}

// runc stores stdio bindings separately from CRIU images. Include them in
// each sealed layer and keep CRIU logs in a different work directory.
func layer(base, op, round string, in io.Reader, out io.Writer) error {
	previous, ok := map[string]string{"initial": "", "delta": "initial", "final": "delta"}[round]
	if !ok {
		return errors.New("invalid checkpoint round")
	}
	dir := filepath.Join(base, round)
	tx := filepath.Base(base)
	var prior map[string][]byte
	if previous != "" {
		_, blocks, _, err := native.Capture(filepath.Join(base, previous), nil)
		if err != nil {
			return err
		}
		prior = blocks
	}
	switch op {
	case "cmotion-send":
		im, _, sent, err := native.Capture(dir, prior)
		if err != nil {
			return err
		}
		fds, err := os.ReadFile(filepath.Join(dir, "descriptors.json"))
		if err != nil {
			return err
		}
		sum, err := digest(dir)
		if err != nil {
			return err
		}
		return native.Send(out, native.Message{Op: round, Tx: tx, Image: im, Descriptors: fds,
			Bytes: sent + int64(len(fds)), ImageDigest: sum})
	case "cmotion-receive":
		m, err := native.Receive(in)
		if err != nil {
			return err
		}
		// This command accepts one sealed layer per invocation. Never
		// acknowledge a valid prefix of a concatenated transfer.
		var trailing [1]byte
		if _, err := io.ReadFull(in, trailing[:]); err != io.EOF {
			return errors.New("trailing checkpoint data or incomplete stream close")
		}
		var descriptors []string
		if m.Tx != tx || m.Op != round || m.Image == nil || !idPattern.MatchString(m.ImageDigest) ||
			len(m.Descriptors) > 1024 || json.Unmarshal(m.Descriptors, &descriptors) != nil || len(descriptors) != 3 ||
			descriptors[0] != "/dev/null" || !pipe.MatchString(descriptors[1]) || !pipe.MatchString(descriptors[2]) {
			return errors.New("unexpected OCI layer or stdio descriptors")
		}
		tmp, err := os.MkdirTemp(base, "receive-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		installed, err := m.Image.Install(tmp, prior)
		if err != nil {
			return err
		}
		count := int64(len(m.Descriptors))
		for key, block := range m.Image.Blocks {
			if installed[key] == nil || prior[key] != nil {
				return errors.New("unexpected or repeated checkpoint block")
			}
			count += int64(len(block))
		}
		if count != m.Bytes {
			return errors.New("checkpoint transfer length mismatch")
		}
		if err = os.WriteFile(filepath.Join(tmp, "descriptors.json"), m.Descriptors, 0600); err != nil {
			return err
		}
		sum, err := digest(tmp)
		if err != nil || sum != m.ImageDigest {
			return errors.New("checkpoint verification failed")
		}
		if err = os.Rename(tmp, dir); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(receipt{m.Bytes, sum})
	}
	return fmt.Errorf("unsupported transfer operation %q", op)
}
