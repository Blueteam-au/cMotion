//go:build cmotion_pair && linux && (amd64 || arm64)

package main

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

// Linux UAPI linux/fsverity.h for the two supported 64-bit pair ABIs.
// Only the first, large CRIU page file is eligible. Never enable this
// on application data. Both workers use a fixed, private file name.
const (
	enableVerity  = 0x40806685
	measureVerity = 0xc0046686
	veritySHA256  = 1
)

func enableInitial(dir string) error {
	p := filepath.Join(dir, "pages-1.img")
	st, err := os.Lstat(dir)
	if err != nil || !st.IsDir() {
		return errChain
	}
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err = f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() <= native.MaxInitialPages || st.Size() > maxPairPages || st.Size()%4096 != 0 || st.Sys().(*syscall.Stat_t).Nlink != 1 {
		return errChain
	}
	// Version 1, SHA-256, 4096-byte blocks, no salt or signature.
	arg := [32]uint32{1, veritySHA256, 4096}
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), enableVerity, uintptr(unsafe.Pointer(&arg[0]))); e != 0 {
		return e
	}
	sum, err := pageMeasurement(f)
	if err != nil || len(sum) != sha256.Size {
		return errChain
	}
	return nil
}

func pageMeasurement(f *os.File) ([]byte, error) {
	var arg struct {
		Algorithm uint16
		Length    uint16
		Digest    [sha256.Size]byte
	}
	arg.Length = sha256.Size
	_, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), measureVerity, uintptr(unsafe.Pointer(&arg)))
	if errors.Is(e, syscall.ENODATA) || errors.Is(e, syscall.EOPNOTSUPP) || errors.Is(e, syscall.ENOTTY) {
		// Ordinary tmpfs uses the full ordered user-space hash. It cannot
		// match a previously sealed verity digest, even on same-size files.
		return nil, nil
	}
	if e != 0 {
		return nil, e
	}
	if arg.Algorithm != veritySHA256 || arg.Length != sha256.Size {
		return nil, errChain
	}
	return arg.Digest[:], nil
}
