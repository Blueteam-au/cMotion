//go:build !cmotion_postexit

package main

// Standard builds require a restore ticket and never honor a terminal permit.
func (s spec) postExit(string, string, ticket) (bool, error) { return false, nil }
