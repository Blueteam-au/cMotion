//go:build linux && (amd64 || arm64)

package migration

import (
	"context"
	"os"
	"syscall"
	"unsafe"
)

// Go's frozen syscall package omits pidfd_open and process_madvise.
// Linux amd64 and arm64 share these syscall numbers and iovec layout.
func openProcess(pid int) (*os.File, error) {
	const pidfdOpen = 434
	fd, _, errno := syscall.Syscall(pidfdOpen, uintptr(pid), 0, 0)
	if errno != 0 {
		return nil, errno
	}
	return os.NewFile(fd, "c4-pidfd"), nil
}

func exited(ctx context.Context, process *os.File) bool {
	const pollIn = 1
	p := struct {
		FD              int32
		Events, Revents int16
	}{FD: int32(process.Fd()), Events: pollIn}
	for ctx.Err() == nil {
		timeout := syscall.Timespec{Nsec: 25_000_000}
		n, _, errno := syscall.Syscall6(syscall.SYS_PPOLL, uintptr(unsafe.Pointer(&p)), 1, uintptr(unsafe.Pointer(&timeout)), 0, 0, 0)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 || n != 0 {
			return errno == 0 && p.Revents&pollIn != 0
		}
	}
	return false
}

func collapse(process *os.File, address, size uint64) error {
	const processMadvise, madvCollapse = 440, 25
	// This address belongs to the other process. Never dereference it here.
	vec := struct{ Base, Length uint64 }{address, size}
	for {
		n, _, errno := syscall.Syscall6(processMadvise, process.Fd(), uintptr(unsafe.Pointer(&vec)), 1, madvCollapse, 0, 0)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return errno
		}
		if uint64(n) != size {
			return syscall.EIO
		}
		return nil
	}
}
