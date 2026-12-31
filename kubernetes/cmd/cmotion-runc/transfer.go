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
	verity := op == "cmotion-send-verity" || op == "cmotion-receive-verity"
	if verity || op == "cmotion-send-bulk" || op == "cmotion-receive-bulk" {
		if index != 0 || !idPattern.MatchString(tx) {
			return errChain
		}
		return bulkInitial(dir, tx, strings.HasPrefix(op, "cmotion-send-"), verity, in, out)
	}
	send, receive := native.Send, native.Receive
	primed := op == "cmotion-send-primed" || op == "cmotion-receive-primed"
	packed := primed || op == "cmotion-send-packed" || op == "cmotion-receive-packed"
	if packed {
		if index != 2 || !idPattern.MatchString(tx) || maxPairPages == native.MaxInitialPages {
			return errChain
		}
		op = strings.TrimSuffix(strings.TrimSuffix(op, "-primed"), "-packed") + "-tracked-pages"
		send, receive = sendPacked, receivePacked
	}
	op, pages := strings.CutSuffix(op, "-pages")
	op, tracked := strings.CutSuffix(op, "-tracked")
	onlyPages := tracked && index < 2
	wire := round
	capture := native.Capture
	if pages {
		wire = "pages-" + round
		capture = native.CapturePages
		if tracked && index == 0 {
			capture = native.CaptureInitialPages
		}
	}
	if tracked {
		if pages {
			wire = "v2-" + wire
		}
		wire = "tracked-" + wire
	}
	if packed {
		wire = "binary-" + wire
		if primed {
			wire = "primed-" + wire
		}
	}
	seal := func(path string, source bool) (trackedReceipt, error) {
		if tracked {
			return trackedSeal(path, index, source, pages)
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
		var blocks map[string][]byte
		var err error
		if tracked && pages && index == 1 {
			// A bulk pre-dump has no in-memory deduplication index.
			// CRIU already skips clean pages. Still bind every byte of
			// the parent to the chain in seal() on both workers.
			info, statErr := os.Lstat(filepath.Join(previous, "pages-1.img"))
			if statErr != nil || !info.Mode().IsRegular() || info.Size() > maxPairPages {
				return errChain
			}
			if info.Size() <= native.MaxInitialPages {
				blocks, err = native.IndexInitialPages(previous)
			} else {
				wire = "bulk-" + wire
			}
		} else {
			blocks, err = native.Index(previous, pages)
		}
		if err != nil {
			return err
		}
		prior = blocks
	}
	switch op {
	case "cmotion-send":
		if primed {
			// The deduplication index is only an accelerator. Wait for
			// an exact one-use signal on the private worker pipe before
			// reading the final image. Recheck all seals afterwards.
			if n, err := io.WriteString(out, "+\n"); err != nil || n != 2 {
				return errChain
			}
			signal, err := io.ReadAll(io.LimitReader(in, 66))
			if err != nil || string(signal) != tx+"\n" {
				return errChain
			}
		}
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			return errChain
		}
		var proof trackedReceipt
		var sealErr error
		var wait chan struct{}
		if primed {
			// Both operations read the frozen image independently. Never
			// emit a frame until the full ancestry seal has completed.
			wait = make(chan struct{})
			go func() {
				defer close(wait)
				proof, sealErr = seal(dir, true)
			}()
		}
		im, _, sent, err := capture(dir, prior)
		if wait != nil {
			<-wait
		}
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
		if !primed {
			proof, sealErr = seal(dir, true)
		}
		if sealErr != nil {
			return sealErr
		}
		return send(out, native.Message{Op: wire, Tx: tx, Image: im, Descriptors: fds,
			Bytes: sent + int64(len(fds)), ImageDigest: proof.Digest})
	case "cmotion-receive":
		m, err := receive(in)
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
			if pages && index == 0 {
				install = m.Image.InstallInitialPages
			}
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
		proof.Packed = packed
		proof.Primed = primed
		if tracked {
			return json.NewEncoder(out).Encode(proof)
		}
		return json.NewEncoder(out).Encode(proof.receipt)
	}
	return fmt.Errorf("unsupported transfer operation %q", op)
}
