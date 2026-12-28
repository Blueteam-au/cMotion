package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const composeLabel = "com.docker.compose."

var flowImage = regexp.MustCompile(`^netns-(ct|exp)-[0-9]+\.img$`)

// Each fresh Docker network holder owns its resolver, including a new
// loopback port. CRIU saves connection tracking even for external netns.
// Replaying a previous namespace's NAT mappings can send DNS requests to
// the old port. Keep those two raw image types outside both restore trees.
// Also run on rollback, which can happen before the memory transfer starts.
func (n *node) excludeOldFlows() error {
	if n.member == nil {
		return nil
	}
	dir := n.memoryDir(0, true)
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, f := range files {
		if !flowImage.MatchString(f.Name()) {
			continue
		}
		if !f.Type().IsRegular() {
			return errors.New("unexpected netfilter checkpoint entry")
		}
		if err := os.Rename(filepath.Join(dir, f.Name()), n.work(f.Name())); err != nil {
			return err
		}
	}
	return nil
}

func inspectObject[T any](kind, name string) (*T, error) {
	resp, err := engine.Get("http://docker/v1.52/" + kind + "/" + name)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("inspect %s %s: Docker HTTP %d", kind, name, resp.StatusCode)
	}
	var v T
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2*mib)).Decode(&v); err != nil {
		return nil, err
	}
	return &v, nil
}

type bridge struct {
	Name, Driver string
	Labels       map[string]string
	Containers   map[string]struct{ Name string }
}

func (n *node) networkName() string { return n.h.Name + "_default" }

// Retain an empty, labelled bridge on the inactive peer. A recovered
// transaction can safely reuse it without detaching anyone else's endpoints.
func (n *node) network(create bool) error {
	name := n.networkName()
	b, err := inspectObject[bridge]("networks", name)
	if err != nil {
		return err
	}
	if b == nil {
		if !create {
			if n.source {
				return errors.New("owner network is missing")
			}
			return nil
		}
		_, err = docker("network", "create", "--driver", "bridge", "--label", label+"fingerprint="+n.owner.Fingerprint,
			"--label", composeLabel+"project="+n.h.Name, "--label", composeLabel+"network=default", name)
		if err != nil {
			return err
		}
		return n.network(false)
	}
	if b.Name != name || b.Driver != "bridge" || b.Labels[label+"fingerprint"] != n.owner.Fingerprint ||
		b.Labels[composeLabel+"project"] != n.h.Name || b.Labels[composeLabel+"network"] != "default" {
		return errors.New("unexpected Compose network identity")
	}
	wanted := make(map[string]bool)
	for _, m := range n.project.members {
		wanted["c4m-net-"+n.h.Name+"."+m.name] = true
	}
	for _, ep := range b.Containers {
		if !wanted[ep.Name] {
			return errors.New("foreign endpoint on project network")
		}
	}
	return nil
}

type endpointSettings struct {
	IPAddress string
	Aliases   []string
}

func (n *node) serviceAddress(holder *instance) (string, int, error) {
	if n.member == nil {
		return n.ip, n.w.Port, nil
	}
	if !holder.live() || holder.HostConfig.NetworkMode != n.networkName() || len(holder.NetworkSettings.Networks) != 1 {
		return "", 0, errors.New("unexpected service network")
	}
	ep := holder.NetworkSettings.Networks[n.networkName()]
	ip, err := netip.ParseAddr(ep.IPAddress)
	if err != nil || !ip.Is4() || !ip.IsPrivate() || !slices.Contains(ep.Aliases, n.member.name) {
		return "", 0, errors.New("missing project IP address or service alias")
	}
	if n.member.published != 0 {
		return n.ip, n.member.published, nil
	}
	return ep.IPAddress, n.w.Port, nil
}

func (n *node) networkArgs() []string {
	port := n.w.Port
	var args []string
	if n.member != nil {
		args = append(args, "--network", n.networkName(), "--network-alias", n.member.name)
		port = n.member.published
	}
	if port != 0 {
		args = append(args, "-p", fmt.Sprintf("%s:%d:%d", n.ip, port, n.w.Port))
	}
	return args
}

type dockerVolume struct {
	Name, Driver, Mountpoint string
	Options, Labels          map[string]string
}

func (n *node) named() bool { return n.mountSpec != nil && n.mountSpec.kind == "volume" }

func (n *node) checkNamed(v *dockerVolume) error {
	if v == nil || v.Name != n.mountSpec.source || v.Driver != "local" || len(v.Options) != 3 ||
		v.Options["type"] != "none" || v.Options["o"] != "bind" || v.Options["device"] != n.mountDir() ||
		v.Labels[label+"generation"] != n.owner.Generation || v.Labels[label+"fingerprint"] != n.owner.Fingerprint ||
		v.Labels[composeLabel+"project"] != n.h.Name || v.Labels[label+"service"] != n.h.Service ||
		v.Labels[composeLabel+"volume"] != strings.TrimPrefix(n.mountSpec.source, n.h.Name+"_") || !filepath.IsAbs(v.Mountpoint) {
		return errors.New("named volume identity or backing directory mismatch")
	}
	return nil
}

func (n *node) ensureNamed() error {
	name := n.mountSpec.source
	v, err := inspectObject[dockerVolume]("volumes", name)
	if err != nil {
		return err
	}
	if v == nil {
		_, err = docker("volume", "create", "--driver", "local", "--opt", "type=none", "--opt", "o=bind", "--opt", "device="+n.mountDir(),
			"--label", label+"generation="+n.owner.Generation, "--label", label+"fingerprint="+n.owner.Fingerprint,
			"--label", label+"service="+n.h.Service, "--label", composeLabel+"project="+n.h.Name,
			"--label", composeLabel+"volume="+strings.TrimPrefix(name, n.h.Name+"_"), name)
		if err != nil {
			return err
		}
		v, err = inspectObject[dockerVolume]("volumes", name)
		if err != nil {
			return err
		}
	}
	return n.checkNamed(v)
}

func (n *node) dropNamed() error {
	if !n.named() {
		return nil
	}
	v, err := inspectObject[dockerVolume]("volumes", n.mountSpec.source)
	if err != nil || v == nil {
		return err
	}
	if err = n.checkNamed(v); err != nil {
		return err
	}
	_, err = docker("volume", "rm", v.Name)
	return err
}

func (n *node) mountArgs() ([]string, error) {
	var args []string
	for _, d := range n.disks() {
		option := "type=bind,src=" + d.mountDir()
		if d.named() {
			if err := d.ensureNamed(); err != nil {
				return nil, err
			}
			option = "type=volume,volume-nocopy,src=" + d.mountSpec.source
		}
		args = append(args, "--mount", option+",dst="+d.w.Volume.Target)
	}
	return args, nil
}

type dockerMount struct {
	Type, Name, Source, Destination string
	RW                              bool
}

func (n *node) validateMounts(mounts []dockerMount) error {
	if len(mounts) != len(n.disks()) {
		return errors.New("unexpected volume count, including anonymous image volumes")
	}
	for _, d := range n.disks() {
		var mount dockerMount
		for _, m := range mounts {
			if m.Destination == d.w.Volume.Target {
				mount = m
			}
		}
		if !mount.RW {
			return errors.New("missing writable data mount")
		}
		if d.named() {
			v, err := inspectObject[dockerVolume]("volumes", d.mountSpec.source)
			if err != nil {
				return err
			}
			if err = d.checkNamed(v); err != nil {
				return err
			}
			if mount.Type != "volume" || mount.Name != v.Name || mount.Source != v.Mountpoint {
				return errors.New("wrong named volume")
			}
		} else if mount.Type != "bind" || mount.Source != d.mountDir() {
			return errors.New("wrong bind mount")
		}
	}
	return nil
}

// Bind roots are dedicated, administrator-owned paths. Never overlay
// existing contents or follow a symlink to a different host directory.
func checkDirectory(path string, empty bool) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return errors.New("invalid managed mount directory")
	}
	for dir := path; dir != "/"; dir = filepath.Dir(dir) {
		st, err := os.Lstat(dir)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !st.IsDir() {
			return errors.New("mount path contains a symlink or non-directory")
		}
	}
	if empty {
		entries, err := os.ReadDir(path)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if len(entries) != 0 {
			return errors.New("mount point has existing contents")
		}
	}
	return nil
}

func (n *node) checkVacant() error {
	if n.named() {
		v, err := inspectObject[dockerVolume]("volumes", n.mountSpec.source)
		if err != nil {
			return err
		}
		if v != nil {
			return errors.New("named volume already exists")
		}
	}
	return checkDirectory(n.mountDir(), true)
}

func (n *node) serviceArgs() []string {
	if n.member == nil {
		return nil
	}
	args := []string{"--label", composeLabel + "project=" + n.h.Name,
		"--label", composeLabel + "service=" + n.h.Service, "--label", composeLabel + "config-hash=" + n.owner.Fingerprint,
		"--label", composeLabel + "container-number=1", "--label", composeLabel + "oneoff=False"}
	for _, kv := range n.member.env {
		args = append(args, "--env", kv)
	}
	return args
}
