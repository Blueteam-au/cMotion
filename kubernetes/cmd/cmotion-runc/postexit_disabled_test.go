//go:build !cmotion_postexit

package main

import "testing"

func TestDefaultAdapterAlwaysRequiresRestore(t *testing.T) {
	for _, op := range []string{"create", "start"} {
		if allowed, err := (spec{uid: dstUID, kind: "container"}).postExit(op, cid, ticket{}); allowed || err != nil {
			t.Fatal("unexpected alternative start path")
		}
	}
}
