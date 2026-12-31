//go:build !cmotion_pair

package main

const parallelSupported = false

func parallelTools(string) error               { return errChain }
func confirmFill(string, string, ticket) error { return errChain }
