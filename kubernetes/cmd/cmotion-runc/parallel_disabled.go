//go:build !cmotion_pair

package main

const parallelSupported = false

func initialSize(string) (int64, error)        { return 0, errChain }
func parallelTools(string, bool) error         { return errChain }
func confirmFill(string, string, ticket) error { return errChain }
