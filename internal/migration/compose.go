package migration

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Consume the resolved model from 'docker compose config --format json'.
// Docker owns interpolation, merging and YAML. Strict decoding rejects fields
// for which our managed runtime cannot reproduce the requested semantics.
type composeProject struct {
	Name     string                    `json:"name"`
	Services map[string]composeService `json:"services"`
	Networks map[string]struct {
		Name string   `json:"name"`
		IPAM struct{} `json:"ipam,omitempty"`
	} `json:"networks"`
	Volumes map[string]struct {
		Name   string `json:"name"`
		Driver string `json:"driver,omitempty"`
	} `json:"volumes,omitempty"`
	Settings       composeSettings `json:"x-cmotion,omitempty"`
	LegacySettings composeSettings `json:"x-c4-migrate,omitempty"`
}

type composeSettings map[string]struct {
	HealthPath string         `json:"healthPath"`
	MatchBody  bool           `json:"matchBody,omitempty"`
	Sizes      map[string]int `json:"sizeMiB,omitempty"`
}

type composeService struct {
	Image       string               `json:"image"`
	Command     []string             `json:"command"`
	Entrypoint  []string             `json:"entrypoint"`
	Environment map[string]*string   `json:"environment,omitempty"`
	Memory      string               `json:"mem_limit"`
	ReadOnly    bool                 `json:"read_only"`
	Restart     string               `json:"restart,omitempty"`
	Networks    map[string]*struct{} `json:"networks"`
	DependsOn   map[string]struct {
		Condition string `json:"condition"`
		Required  bool   `json:"required"`
	} `json:"depends_on,omitempty"`
	Expose []string `json:"expose,omitempty"`
	Ports  []struct {
		Mode      string `json:"mode"`
		Target    int    `json:"target"`
		Published string `json:"published"`
		Protocol  string `json:"protocol"`
	} `json:"ports,omitempty"`
	Mounts []composeMount `json:"volumes,omitempty"`
}

type composeMount struct {
	Type   string `json:"type"`
	Source string `json:"source"`
	Target string `json:"target"`
	Bind   *struct {
		Create bool `json:"create_host_path"`
	} `json:"bind,omitempty"`
	Volume *struct {
		NoCopy bool `json:"nocopy"`
	} `json:"volume,omitempty"`
}

type projectMount struct {
	kind, source string
	volume       Volume
}

type member struct {
	name      string
	spec      Workload
	published int
	env       []string
	mounts    []projectMount
}

type projectPlan struct {
	members   []member // Stable lexical order assigns a dedicated CRIU slot.
	levels    [][]int  // Dependency order for cold maintenance only.
	port      int
	diskBytes int64
}

func (w Workload) ingressPort() int {
	if w.project != nil {
		return w.project.port
	}
	return w.Port
}

func (w Workload) hasDisks() bool {
	return w.Volume != nil || w.project != nil && w.project.diskBytes != 0
}

const maxServices = 8

var envName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)
var volumeName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

func (p *composeProject) compile(name string) (*projectPlan, error) {
	entries := p.Settings
	if p.LegacySettings != nil {
		if entries != nil {
			return nil, errors.New("choose one Compose extension, x-cmotion or x-c4-migrate")
		}
		entries = p.LegacySettings
	}
	if !safeName.MatchString(name) || p.Name != name || len(p.Services) < 1 || len(p.Services) > maxServices || len(entries) != len(p.Services) {
		return nil, fmt.Errorf("expected matching project name, 1..%d services and one x-cmotion entry per service", maxServices)
	}
	if len(p.Networks) != 1 || p.Networks["default"].Name != name+"_default" {
		return nil, errors.New("only the private project default network is supported")
	}
	plan := new(projectPlan)
	used := make(map[string]bool)
	for _, id := range slices.Sorted(maps.Keys(p.Services)) {
		s := p.Services[id]
		settings := entries[id]
		if !safeName.MatchString(id) || !s.ReadOnly || (s.Restart != "" && s.Restart != "no") ||
			s.Entrypoint != nil || (s.Command != nil && len(s.Command) == 0) {
			return nil, fmt.Errorf("%s: require a valid service name, read_only, default entrypoint and no automatic restart", id)
		}
		if _, ok := s.Networks["default"]; !ok || len(s.Networks) != 1 {
			return nil, fmt.Errorf("%s: use only the default network", id)
		}
		size, err := strconv.ParseInt(s.Memory, 10, 64)
		if err != nil || size%mib != 0 {
			return nil, fmt.Errorf("%s: mem_limit must be whole MiB", id)
		}
		m := member{name: id, spec: Workload{Image: s.Image, Command: s.Command, MemoryMiB: int(size / mib), HealthPath: settings.HealthPath, MatchBody: settings.MatchBody}}
		for _, key := range slices.Sorted(maps.Keys(s.Environment)) {
			v := s.Environment[key]
			if !envName.MatchString(key) || v == nil || strings.ContainsRune(*v, 0) {
				return nil, fmt.Errorf("%s: invalid or unresolved environment variable", id)
			}
			m.env = append(m.env, key+"="+*v)
		}
		switch {
		case len(s.Ports) == 1 && len(s.Expose) == 0:
			pub := s.Ports[0]
			m.published, err = strconv.Atoi(pub.Published)
			if err != nil || m.published < 1 || m.published > 65535 || pub.Protocol != "tcp" || pub.Mode != "ingress" || plan.port != 0 {
				return nil, errors.New("require exactly one fixed published TCP port for the entire project")
			}
			m.spec.Port = pub.Target
			plan.port = m.published
		case len(s.Ports) == 0 && len(s.Expose) == 1:
			m.spec.Port, err = strconv.Atoi(strings.TrimSuffix(s.Expose[0], "/tcp"))
			if err != nil {
				return nil, fmt.Errorf("%s: expected one exposed TCP port", id)
			}
		default:
			return nil, fmt.Errorf("%s: publish one ingress port or expose one private port", id)
		}
		if err := m.spec.validate(); err != nil {
			return nil, fmt.Errorf("%s: %w", id, err)
		}
		if len(s.Mounts) > 8 || len(s.Mounts) != len(settings.Sizes) {
			return nil, fmt.Errorf("%s: specify sizeMiB per target for up to eight mounts", id)
		}
		for _, mount := range s.Mounts {
			v := projectMount{kind: mount.Type, source: mount.Source, volume: Volume{Target: mount.Target, SizeMiB: settings.Sizes[mount.Target]}}
			switch mount.Type {
			case "volume":
				vol, ok := p.Volumes[mount.Source]
				if !ok || !volumeName.MatchString(mount.Source) || vol.Name != p.Name+"_"+mount.Source || (vol.Driver != "" && vol.Driver != "local") || mount.Bind != nil {
					return nil, fmt.Errorf("%s: use a project-local named volume", id)
				}
				v.source = vol.Name
			case "bind":
				base := "/srv/c4-migrate/" + p.Name
				if mount.Volume != nil || filepath.Dir(mount.Source) != base || filepath.Clean(mount.Source) != mount.Source || !safeName.MatchString(filepath.Base(mount.Source)) {
					return nil, fmt.Errorf("%s: bind source must be %s/<name>", id, base)
				}
			default:
				return nil, fmt.Errorf("%s: unsupported volume type", id)
			}
			if used[v.source] {
				return nil, fmt.Errorf("%s: mounts must have a single writer", id)
			}
			used[v.source] = true
			for _, existing := range m.mounts {
				a, b := mount.Target+"/", existing.volume.Target+"/"
				if strings.HasPrefix(a, b) || strings.HasPrefix(b, a) {
					return nil, fmt.Errorf("%s: overlapping volume targets", id)
				}
			}
			test := m.spec
			test.Volume = &v.volume
			if err := test.validate(); err != nil {
				return nil, fmt.Errorf("%s: %w", id, err)
			}
			plan.diskBytes += test.diskBytes()
			m.mounts = append(m.mounts, v)
		}
		if len(m.mounts) > 0 {
			m.spec.Volume = &m.mounts[0].volume
		}
		plan.members = append(plan.members, m)
	}
	for id := range p.Volumes {
		if !used[name+"_"+id] {
			return nil, fmt.Errorf("volume %s is not attached to a service", id)
		}
	}
	if plan.port == 0 {
		return nil, errors.New("project has no published ingress")
	}
	started := make(map[string]bool)
	for len(started) < len(plan.members) {
		var level []int
		for i, m := range plan.members {
			ready := !started[m.name]
			for dep, d := range p.Services[m.name].DependsOn {
				if _, ok := p.Services[dep]; !ok || !d.Required || d.Condition != "service_started" {
					return nil, fmt.Errorf("%s: require unconditional service_started dependencies", m.name)
				}
				ready = ready && started[dep]
			}
			if ready {
				level = append(level, i)
			}
		}
		if len(level) == 0 {
			return nil, errors.New("circular Compose dependencies")
		}
		for _, i := range level {
			started[plan.members[i].name] = true
		}
		plan.levels = append(plan.levels, level)
	}
	return plan, nil
}

func renderCompose(file string, out io.Writer) error {
	raw, err := run(45*time.Second, "docker", "compose", "-f", file, "config", "--format", "json")
	if err != nil {
		return err
	}
	var project composeProject
	if err := strict([]byte(raw), &project); err != nil {
		return fmt.Errorf("unsupported Compose model: %w", err)
	}
	if _, err = project.compile(project.Name); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(map[string]any{project.Name: map[string]any{"compose": project}})
}
