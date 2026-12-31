//go:build !cmotion_pair

package main

import (
	"io"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/native"
)

const maxPairPages = native.MaxInitialPages

func sendPacked(io.Writer, native.Message) error      { return errChain }
func receivePacked(io.Reader) (native.Message, error) { return native.Message{}, errChain }

func bulkInitial(string, string, bool, bool, io.Reader, io.Writer) error { return errChain }
