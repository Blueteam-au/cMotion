package main

import (
	"errors"
	"syscall"
)

func metadata(path string) error {
	n, err := syscall.Listxattr(path, nil)
	if err != nil {
		return err
	}
	if n != 0 {
		return errors.New("extended attributes and ACLs require a different replication protocol")
	}
	return nil
}
