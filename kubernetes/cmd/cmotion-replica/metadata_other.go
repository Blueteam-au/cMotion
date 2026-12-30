//go:build !linux

package main

import "os"

// The executable refuses other platforms. Portable tests exercise the
// protocol and filesystem checks independently of Linux extended attributes.
func metadata(string) error { return nil }

func fileMount(*os.File) (string, error) { return "test", nil }
