//go:build !cmotion_pair || !linux || (!amd64 && !arm64)

package main

import "os"

func enableInitial(string) error               { return errChain }
func pageMeasurement(*os.File) ([]byte, error) { return nil, nil }
