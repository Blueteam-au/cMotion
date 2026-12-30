// Package csistatus defines private read-only CSI observations. It has no
// dependency on gRPC or the CSI bindings. Never persist raw provider IDs.
package csistatus

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	schema     = "cmotion.csi.v1"
	MaxVolumes = 128
)

var (
	ErrReceipt = errors.New("invalid, incomplete or duplicate CSI observations")
	label      = regexp.MustCompile("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
	key        = regexp.MustCompile("^[0-9a-f]{64}$")
)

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

func digest(domain, data string) string {
	sum := sha256.Sum256([]byte(domain + "\x00" + data))
	return hex.EncodeToString(sum[:])
}

// Domain separation prevents treating a node ID as a volume handle.
func NodeID(id string) string       { return digest("node", id) }
func VolumeID(id string) string     { return digest("volume", id) }
func Version(version string) string { return digest("version", version) }

func Topology(segments map[string]string) string {
	if len(segments) == 0 {
		return ""
	}
	body, _ := json.Marshal(segments)
	return digest("topology", string(body))
}

type Node struct {
	Name                  string `json:"name"`
	ID                    string `json:"id"`
	Topology              string `json:"topology"`
	Limit                 int64  `json:"limit"`
	Stage                 bool   `json:"stage"`
	SingleNodeMultiWriter bool   `json:"singleNodeMultiWriter"`
	VolumeMountGroup      bool   `json:"volumeMountGroup"`
}

type Publication struct {
	Volume   string   `json:"volume"`
	Nodes    []string `json:"nodes"`
	Abnormal bool     `json:"abnormal"`
}

type Controller struct {
	Publish               bool          `json:"publish"`
	Snapshots             bool          `json:"snapshots"`
	Clone                 bool          `json:"clone"`
	SingleNodeMultiWriter bool          `json:"singleNodeMultiWriter"`
	GetVolume             bool          `json:"getVolume"`
	PublishedNodes        bool          `json:"publishedNodes"`
	VolumeCondition       bool          `json:"volumeCondition"`
	Publications          []Publication `json:"publications,omitempty"`
}

type Sample struct {
	Driver     string      `json:"driver"`
	Version    string      `json:"version"`
	Node       *Node       `json:"node,omitempty"`
	Controller *Controller `json:"controller,omitempty"`
}

type Receipt struct {
	Schema       string `json:"schema"`
	ObservedAtMS int64  `json:"observedAtMs"`
	Sample
	Checksum string `json:"checksum"`
}

func (r Receipt) checksum() string {
	r.Checksum = ""
	body, _ := json.Marshal(r)
	return digest(schema, string(body))
}

func (r Receipt) valid() bool {
	if r.Schema != schema || r.ObservedAtMS <= 0 || !Name(r.Driver) || !key.MatchString(r.Version) || r.Version == Version("") ||
		(r.Node == nil) == (r.Controller == nil) || r.Checksum != r.checksum() {
		return false
	}
	if n := r.Node; n != nil {
		return Name(n.Name) && key.MatchString(n.ID) && n.ID != NodeID("") && n.Limit >= 0 && (n.Topology == "" || key.MatchString(n.Topology))
	}
	c := r.Controller
	if len(c.Publications) > MaxVolumes || len(c.Publications) > 0 && (!c.GetVolume || !c.PublishedNodes) {
		return false
	}
	seen := map[string]bool{}
	for _, p := range c.Publications {
		if !key.MatchString(p.Volume) || p.Volume == VolumeID("") || seen[p.Volume] || p.Nodes == nil || len(p.Nodes) > 256 || !slices.IsSorted(p.Nodes) {
			return false
		}
		seen[p.Volume] = true
		for i, id := range p.Nodes {
			if !key.MatchString(id) || id == NodeID("") || i > 0 && id == p.Nodes[i-1] {
				return false
			}
		}
	}
	return true
}

func New(s Sample, now time.Time) (Receipt, error) {
	r := Receipt{Schema: schema, Sample: s, ObservedAtMS: now.UnixMilli()}
	r.Checksum = r.checksum()
	if !r.valid() {
		return Receipt{}, ErrReceipt
	}
	return r, nil
}

func (r Receipt) Fresh(now time.Time) bool {
	return r.ObservedAtMS >= now.Add(-2*time.Minute).UnixMilli() && r.ObservedAtMS <= now.Add(5*time.Second).UnixMilli() && r.valid()
}

// Read accepts only concatenated canonical observer output. A checksum
// detects editing and truncation, never origin. Trust the collector separately.
func Read(src io.Reader) ([]Receipt, error) {
	limited := &io.LimitedReader{R: src, N: (4 << 20) + 1}
	d := json.NewDecoder(limited)
	var rows []Receipt
	seen := map[[2]string]bool{}
	for {
		var raw json.RawMessage
		err := d.Decode(&raw)
		if err == io.EOF && len(rows) > 0 && limited.N > 0 {
			return rows, nil
		}
		var r Receipt
		if err != nil || len(rows) >= 256 || json.Unmarshal(raw, &r) != nil || !r.valid() {
			return nil, ErrReceipt
		}
		canonical, _ := json.Marshal(r)
		var node string
		if r.Node != nil {
			node = r.Node.Name
		}
		k := [2]string{r.Driver, node}
		if !bytes.Equal(canonical, raw) || seen[k] {
			return nil, ErrReceipt
		}
		seen[k] = true
		rows = append(rows, r)
	}
}
