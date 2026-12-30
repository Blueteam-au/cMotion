package mountstate

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"
)

const schema = "cmotion.mounts.v1"

var (
	errReceipt = errors.New("invalid, incomplete or duplicate mount observations")
	uuid       = regexp.MustCompile("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
	mountNS    = regexp.MustCompile(`^mnt:\[[1-9][0-9]*\]$`)
	label      = regexp.MustCompile("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
)

func validName(name string) bool {
	if len(name) > 253 {
		return false
	}
	for _, part := range strings.Split(name, ".") {
		if !label.MatchString(part) {
			return false
		}
	}
	return true
}

// Each receipt covers a single boot and mount namespace. Its checksum
// catches accidental edits. Only trusted node observations may be supplied.
type Receipt struct {
	Schema       string  `json:"schema"`
	Node         string  `json:"node"`
	UID          string  `json:"uid"`
	Boot         string  `json:"boot"`
	Namespace    string  `json:"namespace"`
	ObservedAtMS int64   `json:"observedAtMs"`
	Entries      []Entry `json:"entries"`
	Checksum     string  `json:"checksum"`
}

func (r Receipt) checksum() string {
	r.Checksum = ""
	body, _ := json.Marshal(r)
	return digest(string(body))
}

func (r Receipt) valid() bool {
	return r.Schema == schema && validName(r.Node) && uuid.MatchString(r.UID) && key.MatchString(r.Boot) && key.MatchString(r.Namespace) &&
		r.ObservedAtMS > 0 && r.Entries != nil && len(r.Entries) <= maxEntries && slices.IsSortedFunc(r.Entries, compare) &&
		!slices.ContainsFunc(r.Entries, func(e Entry) bool { return !e.valid() }) && r.Checksum == r.checksum()
}

func New(node, uid, boot, ns string, entries []Entry, now time.Time) (Receipt, error) {
	if !uuid.MatchString(boot) || !mountNS.MatchString(ns) {
		return Receipt{}, errReceipt
	}
	r := Receipt{Schema: schema, Node: node, UID: uid, Boot: digest("boot\x00" + boot), Namespace: digest(boot + "\x00" + ns),
		ObservedAtMS: now.UnixMilli(), Entries: entries}
	r.Checksum = r.checksum()
	if !r.valid() {
		return Receipt{}, errReceipt
	}
	return r, nil
}

// WorkerKey binds a private observation to the API identity, current boot
// and mount view. No boot ID or namespace inode is published in the plan.
func (r Receipt) WorkerKey() string {
	return digest("worker\x00" + r.Node + "\x00" + r.UID + "\x00" + r.Boot + "\x00" + r.Namespace)
}

func (r Receipt) Fresh(now time.Time) bool {
	return r.ObservedAtMS >= now.Add(-2*time.Minute).UnixMilli() && r.ObservedAtMS <= now.Add(5*time.Second).UnixMilli() && r.valid()
}

func (r Receipt) Matches(node, uid, boot string, now time.Time) bool {
	return r.Node == node && r.UID == uid && uuid.MatchString(boot) && r.Boot == digest("boot\x00"+boot) && r.Fresh(now)
}

// Read accepts concatenated outputs from the node observer. Require the
// canonical field order and representation, including explicit zeroes.
// This rejects partial, duplicate, null and case-folded fields.
func Read(src io.Reader) ([]Receipt, error) {
	limited := &io.LimitedReader{R: src, N: (8 << 20) + 1}
	d := json.NewDecoder(limited)
	var rows []Receipt
	names, uids, spaces := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for {
		var raw json.RawMessage
		err := d.Decode(&raw)
		if err == io.EOF && len(rows) > 0 && limited.N > 0 {
			return rows, nil
		}
		var r Receipt
		if err != nil || len(rows) >= 256 || json.Unmarshal(raw, &r) != nil || !r.valid() ||
			names[r.Node] || uids[r.UID] || spaces[r.Namespace] {
			return nil, errReceipt
		}
		canonical, _ := json.Marshal(r)
		var compact bytes.Buffer
		if json.Compact(&compact, raw) != nil || !bytes.Equal(canonical, compact.Bytes()) {
			return nil, errReceipt
		}
		names[r.Node], uids[r.UID], spaces[r.Namespace] = true, true, true
		rows = append(rows, r)
	}
}
