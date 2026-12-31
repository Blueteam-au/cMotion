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
	before := AOFEnd{Count: 1, Chain: fmt.Sprintf("%x", sha1.Sum([]byte(":1")))}
	after := AOFEnd{Count: 2, Chain: fmt.Sprintf("%x", sha1.Sum([]byte(before.Chain+":2")))}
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
		{before, AOFEnd{Count: 3, Chain: after.Chain}, size, sum},
		{before, AOFEnd{Count: 2, Chain: before.Chain}, size, sum},
		{before, before, size, sum},
		{AOFEnd{Count: math.MaxInt64, Chain: before.Chain}, AOFEnd{Count: math.MinInt64, Chain: after.Chain}, size, sum},
		{AOFEnd{Count: 1, Chain: strings.Repeat("z", 40)}, after, size, sum},
		{AOFEnd{}, after, size, sum},
	} {
		if tc.old.MatchesNext(tc.next, tc.n, tc.hash) {
			t.Fatal("accepted inconsistent write", tc)
		}
	}
}

func TestExactCatalogPrefixAndAcknowledgedSuffix(t *testing.T) {
	data := strings.Repeat("x\r\nz", 1<<18)
	check := func(value string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(value))) }
	prefix := catalogSET + data + "\r\n"
	end := AOFEnd{Count: 2, Seed: AOFSeed{PrefixSHA256: check(prefix), ResidentSHA256: check(data + "\n")}}
	log := prefix
	for i := 1; i <= 2; i++ {
		end.Chain = fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("%s:%d", end.Chain, i))))
		log += multi + writes + end.Chain + exec
	}
	if end.Size() != len(log) || !end.Verify([]byte(log)) {
		t.Fatal("correct preload and two writes rejected")
	}
	for _, offset := range []int{0, len(selectZero), len(catalogSET) + 17, len(prefix) - 1, len(prefix) + 1, len(log) - 3} {
		bad := []byte(log)
		bad[offset] ^= 1
		if end.Verify(bad) {
			t.Fatal(offset)
		}
	}
	if end.Verify([]byte(log+"\n")) || end.Verify([]byte(log[:len(log)-1])) {
		t.Fatal("unacknowledged suffix")
	}
	other := end
	other.Seed.ResidentSHA256 = check(data)
	if other.Verify([]byte(log)) {
		t.Fatal("missing cli delimiter or changed value")
	}
	other.Seed = AOFSeed{}
	if other.Verify([]byte(log)) {
		t.Fatal("implicit preload")
	}
	other = end
	other.Count = math.MaxInt64
	if other.Size() != 0 || other.Verify([]byte(log)) {
		t.Fatal("oversized log")
	}
}
