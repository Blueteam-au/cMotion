package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLayoutCannotDisappearBetweenCreateAndStart(t *testing.T) {
	d := t.TempDir()
	if err := os.Mkdir(filepath.Join(d, "claimed"), 0700); err != nil {
		t.Fatal(err)
	}
	want := strings.Repeat("c", 64)
	target := profile{UID: dstUID}
	good := ticket{SourceUID: srcUID, Layout: want, Target: target}
	if good.validate(target) != nil || checkClaimedLayout(d, good) == nil || checkClaimedLayout(d, ticket{}) != nil {
		t.Fatal("unexpected initial claim")
	}
	if err := os.WriteFile(filepath.Join(d, "claimed", "layout"), []byte(want), 0600); err != nil {
		t.Fatal(err)
	}
	if checkClaimedLayout(d, good) != nil || checkClaimedLayout(d, ticket{}) == nil {
		t.Fatal("disabled claimed check")
	}
	good.Layout = strings.Repeat("d", 64)
	if checkClaimedLayout(d, good) == nil {
		t.Fatal("changed layout")
	}
	good.Layout = "unqualified"
	if good.validate(target) == nil {
		t.Fatal("malformed layout")
	}
}
