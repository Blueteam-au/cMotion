//go:build !cmotion_request_fault

package main

func afterPublish() func() { return nil }
