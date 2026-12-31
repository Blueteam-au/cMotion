//go:build cmotion_pair

package main

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

const maxPairPages = native.MaxVerityPages

// Bulk is a single raw first pre-dump on the pinned SSH transport. It
// carries no paths, descriptors, compression, parent or executable state.
// The receiver checks the same v2 seal as all later ancestry checks.
func bulkInitial(dir, tx string, sending, verity bool, in io.Reader, out io.Writer) error {
	header := "cmotion-initial-v1\n" + tx + "\n"
	if verity {
		header = "cmotion-verity-v1\n" + tx + "\n"
	}
	path := dir
	var proof trackedReceipt
	var err error
	if sending {
		if verity {
			if err = enableInitial(dir); err != nil {
				return err
			}
		}
		proof, err = trackedSeal(dir, 0, true, true)
		if err != nil {
			return err
		}
		if n, err := io.WriteString(out, header+proof.Digest); err != nil || n != len(header)+64 {
			return errChain
		}
	} else {
		data := make([]byte, len(header)+64)
		if _, err := io.ReadFull(in, data); err != nil || string(data[:len(header)]) != header || !idPattern.Match(data[len(header):]) || !absent(dir) {
			return errChain
		}
		proof.Digest = string(data[len(header):])
		path, err = os.MkdirTemp(filepath.Dir(dir), "bulk-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(path)
	}
	pageLimit := int64(native.MaxBulkPages)
	if verity {
		pageLimit = maxPairPages
	}
	var total int64
	for _, spec := range []struct {
		name  string
		limit int64
	}{
		{"inventory.img", 1 << 20}, {"pagemap-1.img", 8 << 20}, {"pages-1.img", pageLimit},
	} {
		file := filepath.Join(path, spec.name)
		var size int64
		if sending {
			st, err := os.Lstat(file)
			if err != nil || !st.Mode().IsRegular() {
				return errChain
			}
			size = st.Size()
		} else if err := binary.Read(in, binary.BigEndian, &size); err != nil {
			return err
		}
		if size <= 0 || size > spec.limit || spec.name == "pages-1.img" && size%int64(os.Getpagesize()) != 0 {
			return errChain
		}
		total += size
		if sending {
			if err = binary.Write(out, binary.BigEndian, size); err != nil {
				return err
			}
			f, err := os.Open(file)
			if err != nil {
				return err
			}
			_, err = io.CopyN(out, f, size)
			f.Close()
			if err != nil {
				return err
			}
		} else {
			f, err := os.OpenFile(file, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			_, err = io.CopyN(f, in, size)
			if closeErr := f.Close(); err != nil || closeErr != nil {
				return errChain
			}
		}
	}
	if sending {
		return nil
	}
	var extra [1]byte
	if _, err = io.ReadFull(in, extra[:]); err != io.EOF {
		return errChain
	}
	if verity {
		if err = enableInitial(path); err != nil {
			return err
		}
	}
	actual, err := trackedSeal(path, 0, false, true)
	if err != nil || proof.Digest != actual.Digest {
		return errChain
	}
	if err = os.Rename(path, dir); err != nil {
		return err
	}
	actual.Bytes = total
	actual.FSVerity = verity
	return json.NewEncoder(out).Encode(actual)
}
