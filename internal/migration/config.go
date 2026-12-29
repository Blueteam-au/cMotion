package migration

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	version        = 1
	workerProtocol = 4
	maxMessage     = 64 << 10
	mib            = 1 << 20
	helperImage    = "python@sha256:3ed2b2d6f92e4b4fce1ae0ea0e6759f05799626387ec288962e947565ab7d3dc"
)

type Config struct {
	Migration  Policy              `json:"migration,omitempty"`
	Node       string              `json:"node"`
	Controller string              `json:"controller"`
	Nodes      map[string]Peer     `json:"nodes"`
	Workloads  map[string]Workload `json:"workloads"`
	Hook       string              `json:"hook,omitempty"`
}
type Peer struct {
	Address string `json:"address"`
	SSH     string `json:"ssh,omitempty"`
}
type Workload struct {
	Compose    *composeProject `json:"compose,omitempty"`
	project    *projectPlan
	Image      string   `json:"image"`
	Command    []string `json:"command,omitempty"`
	Port       int      `json:"port"`
	MemoryMiB  int      `json:"memoryMiB"`
	Volume     *Volume  `json:"volume,omitempty"`
	HealthPath string   `json:"healthPath"`
	MatchBody  bool     `json:"matchBody,omitempty"`
}
type Volume struct {
	Target  string `json:"target"`
	SizeMiB int    `json:"sizeMiB"`
}

var (
	safeName  = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)
	safeSSH   = regexp.MustCompile(`^[A-Za-z0-9][a-zA-Z0-9.-]{0,127}$`)
	safeID    = regexp.MustCompile(`^[0-9a-f]{32}$`)
	pinned    = regexp.MustCompile(`^[a-z0-9][a-z0-9./:_-]*@sha256:[0-9a-f]{64}$`)
	mountPath = regexp.MustCompile(`^/[a-zA-Z0-9._/-]+$`)
)

func strict(data []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}
func loadConfig(path string) (Config, error) {
	var c Config
	raw, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	if err = strict(raw, &c); err != nil {
		return c, err
	}
	return c, c.validate()
}
func (w Workload) diskBytes() int64 {
	if w.Volume == nil {
		return 0
	}
	return int64(w.Volume.SizeMiB) * mib
}
func (w Workload) validate() error {
	if !pinned.MatchString(w.Image) {
		return errors.New("image must be pinned by sha256 digest")
	}
	if w.Port < 1 || w.Port > 65535 {
		return errors.New("invalid port")
	}
	if w.MemoryMiB < 32 || w.MemoryMiB > 131072 {
		return errors.New("invalid memoryMiB")
	}
	if !strings.HasPrefix(w.HealthPath, "/") || strings.ContainsAny(w.HealthPath, "\r\n?# ") {
		return errors.New("healthPath must be an HTTP path")
	}
	if v := w.Volume; v != nil {
		if !mountPath.MatchString(v.Target) || filepath.Clean(v.Target) != v.Target || v.SizeMiB < 64 || v.SizeMiB > 65536 {
			return errors.New("use one absolute volume path and 64..65536 MiB")
		}
		switch strings.Split(v.Target, "/")[1] {
		case "dev", "proc", "sys", "etc", "run":
			return errors.New("reserved volume target")
		}
	}
	return nil
}
func (c Config) validate() error {
	if err := c.Migration.validate(); err != nil {
		return err
	}
	if len(c.Nodes) < 2 || len(c.Workloads) == 0 {
		return errors.New("configure at least two nodes and one workload")
	}
	if _, ok := c.Nodes[c.Node]; !ok {
		return errors.New("unknown local node")
	}
	if _, ok := c.Nodes[c.Controller]; !ok {
		return errors.New("unknown controller")
	}
	if c.Controller == c.Node && !filepath.IsAbs(c.Hook) {
		return errors.New("controller needs an absolute handoff hook path")
	}
	seen := map[string]bool{}
	for name, p := range c.Nodes {
		ip, err := netip.ParseAddr(p.Address)
		if !safeName.MatchString(name) || err != nil || !ip.Is4() || !ip.IsPrivate() || seen[p.Address] {
			return fmt.Errorf("node %q needs a unique private IPv4 address and valid name", name)
		}
		seen[p.Address] = true
		if name != c.Controller && !safeSSH.MatchString(p.SSH) {
			return fmt.Errorf("invalid SSH alias for %s", name)
		}
	}
	ports := map[int]bool{}
	limits := map[string]int{}
	for name, w := range c.Workloads {
		if w.Compose != nil {
			if !c.Migration.StageStopped {
				return errors.New("Compose projects require migration.stageStopped")
			}
			if w.Image != "" || w.Command != nil || w.Volume != nil || w.MemoryMiB != 0 || w.Port != 0 || w.HealthPath != "" || w.MatchBody {
				return errors.New("do not combine Compose and single-service fields")
			}
			plan, err := w.Compose.compile(name)
			if err != nil {
				return fmt.Errorf("project %s: %w", name, err)
			}
			w.project = plan
			c.Workloads[name] = w
			for _, m := range plan.members {
				limits[name+"."+m.name] = m.spec.MemoryMiB
			}
		} else if err := w.validate(); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		} else {
			limits[name] = w.MemoryMiB
		}
		if !safeName.MatchString(name) || ports[w.ingressPort()] {
			return fmt.Errorf("invalid workload name or duplicate port for %q", name)
		}
		ports[w.ingressPort()] = true
	}
	for key, size := range c.Migration.HugePageMiB {
		if size > limits[key] {
			return fmt.Errorf("hugePageMiB for %q exceeds the memory limit or names an unknown service", key)
		}
	}
	return nil
}
func (c Config) fingerprint(name string) string {
	w := c.Workloads[name]
	if w.Compose != nil && w.Compose.Settings != nil {
		// Existing owners were recorded using the original Compose field name.
		p := *w.Compose
		p.LegacySettings, p.Settings = p.Settings, nil
		w.Compose = &p
	}
	data, _ := json.Marshal([]any{version, helperImage, c.Controller, c.Nodes, w})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
