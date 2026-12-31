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
	Seed  AOFSeed `json:",omitzero"`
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

// AOFSeed pins the one permitted pre-existing catalog write. Compare both
// the exact on-disk prefix and the digest sampled via redis-cli --raw GET.
// Neither the value nor the transaction bytes belong in a receipt.
type AOFSeed struct {
	PrefixSHA256, ResidentSHA256 string
}

const (
	catalogSET    = selectZero + "*3\r\n$3\r\nSET\r\n$15\r\ncatalog.records\r\n$1048576\r\n"
	CatalogOffset = len(catalogSET) + (1 << 20) + 2
)

func (s AOFSeed) matches(prefix []byte) bool {
	if len(prefix) != CatalogOffset || !bytes.HasPrefix(prefix, []byte(catalogSET)) ||
		!bytes.HasSuffix(prefix, []byte("\r\n")) || fmt.Sprintf("%x", sha256.Sum256(prefix)) != s.PrefixSHA256 {
		return false
	}
	h := sha256.New()
	h.Write(prefix[len(catalogSET) : len(prefix)-2])
	h.Write([]byte{'\n'})
	return hex.EncodeToString(h.Sum(nil)) == s.ResidentSHA256
}

func (w AOFEnd) Size() int {
	base := len(selectZero)
	if w.Seed != (AOFSeed{}) {
		if len(w.Seed.PrefixSHA256) != 64 || len(w.Seed.ResidentSHA256) != 64 {
			return 0
		}
		base = CatalogOffset
	}
	if w.Count < 1 || w.Count > int64((24<<20-base)/perWrite) || len(w.Chain) != 40 {
		return 0
	}
	return base + int(w.Count)*perWrite
}

// Verify checks the actual bytes, including each MULTI/EXEC boundary,
// database selection, and the whole checksum history up to the client.
func (w AOFEnd) Verify(log []byte) bool {
	if len(log) == 0 || len(log) != w.Size() {
		return false
	}
	seeded := w.Seed != (AOFSeed{})
	if seeded {
		if !w.Seed.matches(log[:CatalogOffset]) {
			return false
		}
		log = log[CatalogOffset:]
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
		if !match(multi) || !seeded && i == 1 && !match(selectZero) || !match(writes) || !match(chain) || !match(exec) {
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
	if w.Seed != after.Seed || appended != int64(perWrite) || w.Count < 1 || after.Count <= w.Count || after.Count-w.Count != 1 ||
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
