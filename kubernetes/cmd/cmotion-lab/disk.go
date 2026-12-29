package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	n "github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

const dataPath = "/data/ledger"
const maxDisk = 8 << 20

// The lab only ever appends complete hash-chain records. No replacement,
// truncation or repair of an existing claim is permitted.
func lockDisk() (*os.File, error) {
	dir, err := os.Open(filepath.Dir(dataPath))
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		dir.Close()
		return nil, err
	}
	entries, err := dir.ReadDir(-1)
	valid := err == nil
	for _, e := range entries {
		if !e.Type().IsRegular() || (e.Name() != "ledger" && e.Name() != "receipts.db") {
			valid = false
		}
	}
	if !valid {
		dir.Close()
		return nil, errors.New("expected a private empty or fixture-only local PV")
	}
	return dir, nil
}
func contents(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxDisk+1))
	if err != nil || len(b) > maxDisk || len(b)%65 != 0 {
		return nil, errors.New("oversized or torn local ledger")
	}
	return b, nil
}
func stamp(data []byte) n.Disk {
	return n.Disk{Size: len(data), Digest: n.Hash(data)}
}
func delta(data []byte, base n.Disk, w n.Witness) (n.Disk, error) {
	if base.Size < 0 || base.Size > len(data) || n.Hash(data[:base.Size]) != base.Digest {
		return n.Disk{}, errors.New("divergent destination ledger")
	}
	if w.ID != "" {
		if !w.Persistent || w.Offset != int64(len(data)) || !w.Valid() {
			return n.Disk{}, errors.New("disk offset differs from memory")
		}
		digest := n.Hash(nil)
		for i := 0; i < len(data); i += 65 {
			digest = n.Hash([]byte(fmt.Sprintf("%s/%d", digest, i/65+1)))
			if string(data[i:i+65]) != digest+"\n" {
				return n.Disk{}, errors.New("invalid ledger hash chain")
			}
		}
		if digest != w.Digest {
			return n.Disk{}, errors.New("disk chain differs from memory")
		}
	}
	d := stamp(data)
	d.Data = data[base.Size:]
	return d, nil
}
func appendDelta(path string, d n.Disk) error {
	before, err := contents(path)
	if err != nil {
		return err
	}
	if d.Size > maxDisk || d.Size%65 != 0 || len(before)+len(d.Data) != d.Size || n.Hash(append(before, d.Data...)) != d.Digest {
		return errors.New("invalid disk delta")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.Write(d.Data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	if err = dir.Sync(); err != nil {
		return err
	}
	b, err := contents(path)
	if err != nil || n.Hash(b) != d.Digest {
		return errors.New("ledger readback mismatch")
	}
	return nil
}
