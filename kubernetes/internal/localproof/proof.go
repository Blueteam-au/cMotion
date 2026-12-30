// Package localproof describes a final replica observed before or after a
// local rename in the private two-worker lab. Only the worker reads files.
package localproof

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
)

var digest = regexp.MustCompile("^[0-9a-f]{64}$")

// Digest binds the entire worker-issued receipt, including the transaction,
// copy pass and file metadata. Preserve field order across JSON whitespace.
func Digest(receipt json.RawMessage) string {
	var buf bytes.Buffer
	if json.Compact(&buf, receipt) != nil {
		return ""
	}
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

type Observation struct {
	Identity string `json:"identity"`
	Receipt  string `json:"receipt"`
	Location string `json:"location"`
}

type Pair struct {
	Source Observation `json:"source"`
	Target Observation `json:"target"`
}

func (p Pair) At(source, target string) Pair {
	p.Source.Location, p.Target.Location = source, target
	return p
}

// Initial is checked before either directory moves. A location change
// must preserve all other fields, including both directory identities.
func (p Pair) Initial(receipt string) bool {
	return digest.MatchString(receipt) && p.Source.Receipt == receipt && p.Target.Receipt == receipt &&
		digest.MatchString(p.Source.Identity) && digest.MatchString(p.Target.Identity) &&
		p.Source.Identity != p.Target.Identity && p == p.At("active", "final")
}
