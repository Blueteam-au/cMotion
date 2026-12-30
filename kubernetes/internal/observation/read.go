// Package observation decodes compact, private outputs from trusted
// collectors. Receipts are evidence for inspection, never authorization.
package observation

import (
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"strings"
)

var label = regexp.MustCompile("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

func Name(name string) bool {
	if len(name) > 253 {
		return false
	}
	for _, part := range strings.Split(name, ".") {
		if len(part) > 63 || !label.MatchString(part) {
			return false
		}
	}
	return true
}

// Read compares the complete wire representation with a canonical encoding.
// This rejects omitted zeroes, extra, repeated or case-folded fields, and
// nulls that JSON decoding alone can coerce into otherwise valid samples.
func Read[T any, K comparable](src io.Reader, limit int64, invalid error, validate func(T) (K, bool)) ([]T, error) {
	in := &io.LimitedReader{R: src, N: limit + 1}
	decoder := json.NewDecoder(in)
	var rows []T
	seen := map[K]bool{}
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if err == io.EOF && len(rows) > 0 && in.N > 0 {
			return rows, nil
		}
		var r T
		if err != nil || len(rows) >= 256 || json.Unmarshal(raw, &r) != nil {
			return nil, invalid
		}
		k, ok := validate(r)
		canonical, err := json.Marshal(r)
		if !ok || seen[k] || err != nil || !bytes.Equal(canonical, raw) {
			return nil, invalid
		}
		seen[k] = true
		rows = append(rows, r)
	}
}
