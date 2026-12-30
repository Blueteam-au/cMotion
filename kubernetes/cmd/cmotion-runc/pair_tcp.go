//go:build cmotion_pair

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// Issued once on the destination by the isolated two-worker runner, never
// supplied through Kubernetes. It cannot authorize a Pod IP or another
// container, boot, transfer, volume, address or workload image.
type pairPermit struct {
	Boot, Peer, SourceUID, UID, Tx string
	Deadline                       int64
}

const sessionImage = "docker.io/library/redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2"

func (p pairPermit) valid(t ticket, boot string, now int64) bool {
	x := t.Target
	return t.validate(x) == nil && t.SessionIP == "10.42.250.21" && x.SystemdCgroup &&
		x.QoS == "Burstable" && x.Container == "redis" && x.Image == sessionImage && idPattern.MatchString(x.Digest) &&
		uidPattern.MatchString(p.UID) && p.UID == x.UID && p.SourceUID == t.SourceUID &&
		idPattern.MatchString(p.Tx) && x.Pod == "copy-"+p.Tx[:12] &&
		uidPattern.MatchString(boot) && p.Boot == boot && uidPattern.MatchString(p.Peer) && p.Peer != boot &&
		p.Deadline > now && p.Deadline <= now+120
}

func pairSession(t ticket) bool {
	const base = "/run/cmotion-pair"
	if !uidPattern.MatchString(t.Target.UID) || os.Geteuid() != 0 {
		return false
	}
	path := filepath.Join(base, "session-"+t.Target.UID+".json")
	for _, d := range []string{base, path} {
		info, err := os.Lstat(d)
		if err != nil || info.Mode().Perm()&0077 != 0 || d == base && !info.IsDir() ||
			d == path && (!info.Mode().IsRegular() || info.Size() > 1024) {
			return false
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok || st.Uid != 0 {
			return false
		}
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	var p pairPermit
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(&p) == nil && dec.Decode(new(any)) == io.EOF && p.valid(t, strings.TrimSpace(string(boot)), time.Now().Unix())
}
