//go:build !cmotion_pair

package main

// Only a separately built qualification binary can accept a dedicated
// two-host session permit. The normal adapter still requires the VM lab.
func pairSession(ticket) bool { return false }
