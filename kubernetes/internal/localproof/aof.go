package localproof

import (
	"bytes"
	"crypto/sha1" // Matches redis.sha1hex in the isolated integrity workload.
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// AOFEnd identifies the last acknowledged Redis transaction in one
// unpublished copy. Only the test script's append-only format is supported.
// This verifier never emits bytes for use in recovery.
type AOFEnd struct {
	Count int64
	Chain string
}

const (
	multi      = "*1\r\n$5\r\nMULTI\r\n"
	selectZero = "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n"
	writes     = "*2\r\n$4\r\nincr\r\n$5\r\ncount\r\n*3\r\n$3\r\nset\r\n$5\r\nchain\r\n$40\r\n"
	exec       = "\r\n*1\r\n$4\r\nEXEC\r\n"
	perWrite   = len(multi) + len(writes) + 40 + len(exec)
)

func (w AOFEnd) Size() int {
	if w.Count < 1 || w.Count > int64((24<<20-len(selectZero))/perWrite) || len(w.Chain) != 40 {
		return 0
	}
	return len(selectZero) + int(w.Count)*perWrite
}

// Verify checks the actual bytes, including each MULTI/EXEC boundary,
// database selection, and the whole checksum history up to the client.
func (w AOFEnd) Verify(log []byte) bool {
	if len(log) == 0 || len(log) != w.Size() {
		return false
	}
	match := func(part string) bool {
		if !bytes.HasPrefix(log, []byte(part)) {
			return false
		}
		log = log[len(part):]
		return true
	}
	chain := ""
	for i := int64(1); i <= w.Count; i++ {
		chain = fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("%s:%d", chain, i))))
		if !match(multi) || i == 1 && !match(selectZero) || !match(writes) || !match(chain) || !match(exec) {
			return false
		}
	}
	return len(log) == 0 && chain == w.Chain
}

// MatchesNext checks the acknowledgement and a separately sampled digest
// of the bytes appended by one release. The existing AOF can include a
// preload. Its prefix, open file and offset must be verified independently.
// Only the known Redis script and a previously selected DB 0 qualify.
func (w AOFEnd) MatchesNext(after AOFEnd, appended int64, digest string) bool {
	if appended != int64(perWrite) || w.Count < 1 || after.Count <= w.Count || after.Count-w.Count != 1 ||
		len(w.Chain) != 40 {
		return false
	}
	if _, err := hex.DecodeString(w.Chain); err != nil {
		return false
	}
	next := fmt.Sprintf("%x", sha1.Sum([]byte(fmt.Sprintf("%s:%d", w.Chain, after.Count))))
	if next != after.Chain {
		return false
	}
	sum := sha256.Sum256([]byte(multi + writes + next + exec))
	return digest == hex.EncodeToString(sum[:])
}
