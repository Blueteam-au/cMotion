package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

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
	index := slices.Index(rounds[:], round)
	if index < 0 {
		return errors.New("invalid checkpoint round")
	}
	dir := filepath.Join(base, round)
	tx := filepath.Base(base)
	op, tracked := strings.CutSuffix(op, "-tracked")
	onlyPages := tracked && index < 2
	wire := round
	if tracked {
		wire = "tracked-" + round
	}
	seal := func(path string, source bool) (trackedReceipt, error) {
		if tracked {
			return trackedSeal(path, index, source)
		}
		sum, err := digest(path)
		return trackedReceipt{receipt: receipt{Digest: sum}}, err
	}
	var prior map[string][]byte
	var previous string
	if index > 0 {
		previous = filepath.Join(base, rounds[index-1])
		if info, err := os.Lstat(previous); err != nil || !info.IsDir() {
			return errChain
		}
		_, blocks, _, err := native.Capture(previous, nil)
		if err != nil {
			return err
		}
		prior = blocks
	}
	switch op {
	case "cmotion-send":
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			return errChain
		}
		im, _, sent, err := native.Capture(dir, prior)
		if err != nil {
			return err
		}
		var fds []byte
		if !onlyPages {
			path := filepath.Join(dir, "descriptors.json")
			if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() || info.Size() > 1024 {
				return errors.New("invalid stdio descriptors file")
			}
			fds, err = os.ReadFile(path)
			if err != nil {
				return err
			}
		}
		proof, err := seal(dir, true)
		if err != nil {
			return err
		}
		return native.Send(out, native.Message{Op: wire, Tx: tx, Image: im, Descriptors: fds,
			Bytes: sent + int64(len(fds)), ImageDigest: proof.Digest})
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
		validFDs := len(m.Descriptors) == 0
		if !onlyPages {
			validFDs = len(m.Descriptors) <= 1024 && json.Unmarshal(m.Descriptors, &descriptors) == nil && len(descriptors) == 3 &&
				descriptors[0] == "/dev/null" && pipe.MatchString(descriptors[1]) && pipe.MatchString(descriptors[2])
		}
		if m.Tx != tx || m.Op != wire || m.Image == nil || !idPattern.MatchString(m.ImageDigest) || !validFDs {
			return errors.New("unexpected OCI layer or stdio descriptors")
		}
		tmp, err := os.MkdirTemp(base, "receive-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		install := m.Image.Install
		if onlyPages {
			install = m.Image.InstallPreDump
		}
		installed, err := install(tmp, prior)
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
		if !onlyPages {
			if err = os.WriteFile(filepath.Join(tmp, "descriptors.json"), m.Descriptors, 0600); err != nil {
				return err
			}
		}
		if tracked {
			if err = installParent(tmp, previous, index); err != nil {
				return err
			}
		}
		proof, err := seal(tmp, false)
		if err != nil || proof.Digest != m.ImageDigest {
			return errors.New("checkpoint verification failed")
		}
		if err = os.Rename(tmp, dir); err != nil {
			return err
		}
		proof.Bytes = m.Bytes
		if tracked {
			return json.NewEncoder(out).Encode(proof)
		}
		return json.NewEncoder(out).Encode(proof.receipt)
	}
	return fmt.Errorf("unsupported transfer operation %q", op)
}
