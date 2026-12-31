package main

import (
	"crypto/sha256"
	"io"
	"os"
	"sync"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

// For a page-mode pre-dump, include the ordered SHA-256 checksums of
// fixed-length extents in the versioned parent seal. Each verification
// checks the files, including both checks before release and OCI create.
// The pair-only immutable variant measures the kernel-enforced digest at
// each of the same boundaries. No cached bit can authorize a restore.
const extentSize = 256 << 10

func writePageDigests(out io.Writer, f *os.File, size int64) error {
	if size <= 0 || size > maxPairPages {
		return errChain
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() || st.Size() != size {
		return errChain
	}
	if size > native.MaxInitialPages {
		digest, err := pageMeasurement(f)
		if err != nil {
			return err
		}
		if digest != nil {
			if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() || st.Size() != size {
				return errChain
			}
			// Disjoint lengths from the ordered 256 KiB hashes.
			_, err = out.Write(append([]byte("fsverity-sha256:"), digest...))
			return err
		}
	}
	if size > native.MaxBulkPages {
		// The extra capacity is only available with a measured immutable file.
		return errChain
	}
	n := int((size + extentSize - 1) / extentSize)
	sums := make([][sha256.Size]byte, n)
	workers := min(n, 4)
	if size > native.MaxInitialPages {
		workers = min(n, 8)
	}
	var wg sync.WaitGroup
	failures := make([]error, workers)
	for worker := range workers {
		wg.Go(func() {
			buf := make([]byte, min(size, extentSize))
			for i := worker; i < n; i += workers {
				pos := int64(i) * extentSize
				data := buf[:min(size-pos, extentSize)]
				if _, err := f.ReadAt(data, pos); err != nil {
					failures[worker] = err
					return
				}
				sums[i] = sha256.Sum256(data)
			}
		})
	}
	wg.Wait()
	for _, err := range failures {
		if err != nil {
			return err
		}
	}
	if st, err := f.Stat(); err != nil || st.Size() != size || !st.Mode().IsRegular() {
		return errChain
	}
	for i := range sums {
		if _, err := out.Write(sums[i][:]); err != nil {
			return err
		}
	}
	return nil
}
