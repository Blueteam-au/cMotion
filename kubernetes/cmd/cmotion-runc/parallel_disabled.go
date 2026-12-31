//go:build !cmotion_pair

package main

const parallelSupported = false

func preparePreload(string, string, ticket) error             { return errChain }
func awaitPreload(string, string, string, string) error       { return errChain }
func checkPreloadReady(string, string, ticket) (int64, error) { return 0, errChain }
func initialSize(string) (int64, error)                       { return 0, errChain }
func parallelTools(string, bool) error                        { return errChain }
func confirmFill(string, string, ticket) error                { return errChain }
