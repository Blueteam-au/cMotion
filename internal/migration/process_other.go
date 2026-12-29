//go:build !linux || (!amd64 && !arm64)

package migration

import (
	"context"
	"errors"
	"os"
)

var errProcessPlatform = errors.New("process advice unavailable on this platform")

func openProcess(int) (*os.File, error)       { return nil, errProcessPlatform }
func exited(context.Context, *os.File) bool   { return false }
func collapse(*os.File, uint64, uint64) error { return errProcessPlatform }
