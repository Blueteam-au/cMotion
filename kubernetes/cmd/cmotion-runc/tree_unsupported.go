//go:build !linux || !go1.26

package main

import (
	"errors"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

const treeSupported = false

func (s spec) inspectTree(string, int) (tasktree.Receipt, error) {
	return tasktree.Receipt{}, errors.New("process trees need a Linux build with Go 1.26 process handles")
}

func (s spec) resumeTree(string, int, tasktree.Receipt) error {
	return errors.New("cannot resume process tree without stable process handles")
}
