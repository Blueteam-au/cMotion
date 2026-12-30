package tasktree

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
)

func TestDigestBindsAncestryAndExecutables(t *testing.T) {
	parent, child := sha256.Sum256([]byte("parent")), sha256.Sum256([]byte("child"))
	root, a, b := Member{1, 0, parent}, Member{8, 1, child}, Member{3, 8, child}
	members := []Member{a, b, root}
	r, e := Describe(members)
	if e != nil || r.Count != 3 || !r.Valid() {
		t.Fatal(r, e)
	}
	slices.Reverse(members)
	if got, e := Describe(members); e != nil || got != r {
		t.Fatal("order changed receipt")
	}
	for _, member := range []Member{{3, 1, child}, {9, 8, child}, {3, 8, parent}} {
		if got, e := Describe([]Member{root, a, member}); e != nil || got == r {
			t.Fatal(member, e)
		}
	}
	for _, invalid := range [][]Member{{root}, {a, b}, {root, root}, {root, b}, {root, {1, 1, child}}, {root, {3, 0, child}}, {root, {8, 3, child}, b}, {root, {7, 1, [32]byte{}}}, make([]Member, MaxProcesses+1)} {
		if _, err := Describe(invalid); err == nil {
			t.Fatal("invalid tree accepted")
		}
	}
	for _, bad := range []Receipt{{}, {1, r.Digest}, {MaxProcesses + 1, r.Digest}, {2, "bad"}, {2, strings.Repeat("G", 64)}} {
		if bad.Valid() {
			t.Fatal("invalid receipt accepted")
		}
	}
}
