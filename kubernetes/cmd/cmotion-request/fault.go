//go:build cmotion_request_fault

package main

import "os"

// The fault-enabled disposable lab can lose the whole coordinator between
// a successful status update and the local ownership acknowledgment.
func afterPublish() func() {
	if os.Getenv("CMOTION_REQUEST_FAULT") != "after-publish" {
		return nil
	}
	return func() {
		self, err := os.FindProcess(os.Getpid())
		if err != nil || self.Kill() != nil {
			panic("could not interrupt test coordinator")
		}
	}
}
