package localproof

import (
	"crypto/sha1"
	"crypto/sha256"
	"fmt"
	"math"
	"strings"
	"testing"
)

func TestFirstWriteAfterPreload(t *testing.T) {
	before := AOFEnd{1, fmt.Sprintf("%x", sha1.Sum([]byte(":1")))}
	after := AOFEnd{2, fmt.Sprintf("%x", sha1.Sum([]byte(before.Chain+":2")))}
	appendix := "*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nincr\r\n$5\r\ncount\r\n" +
		"*3\r\n$3\r\nset\r\n$5\r\nchain\r\n$40\r\n" + after.Chain + "\r\n*1\r\n$4\r\nEXEC\r\n"
	size := int64(len(appendix))
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(appendix)))
	if !before.MatchesNext(after, size, sum) {
		t.Fatal("exact acknowledged write refused")
	}
	for _, tc := range []struct {
		old, next AOFEnd
		n         int64
		hash      string
	}{
		{before, after, size - 1, sum},
		{before, after, size + 1, sum},
		{before, after, size, strings.Repeat("c", 64)},
		{before, AOFEnd{3, after.Chain}, size, sum},
		{before, AOFEnd{2, before.Chain}, size, sum},
		{before, before, size, sum},
		{AOFEnd{math.MaxInt64, before.Chain}, AOFEnd{math.MinInt64, after.Chain}, size, sum},
		{AOFEnd{1, strings.Repeat("z", 40)}, after, size, sum},
		{AOFEnd{}, after, size, sum},
	} {
		if tc.old.MatchesNext(tc.next, tc.n, tc.hash) {
			t.Fatal("accepted inconsistent write", tc)
		}
	}
}
