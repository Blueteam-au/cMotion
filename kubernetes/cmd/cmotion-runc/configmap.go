package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"syscall"
)

// Kubelet's AtomicWriter exposes a symlink per key through ..data. Only
// one complete, flat, read-only generation can enter the restore profile.
// Never dereference a key link to read the payload.
var (
	configGeneration = regexp.MustCompile(`^\.\.[0-9]{4}(_[0-9]{2}){5}\.[0-9]{1,10}$`)
	configKey        = regexp.MustCompile(`^[a-zA-Z0-9_][-a-zA-Z0-9_.]{0,252}$`)
	errConfig        = errors.New("unexpected ConfigMap mount, generation, ownership or contents")
)

const configVolume = "volumes/kubernetes.io~configmap/settings"

func configMount(m object, podDir string) error {
	if m["type"] != "bind" || m["source"] != podDir+configVolume || m["destination"] != "/config" {
		return errConfig
	}
	options, _ := m["options"].([]any)
	expected := map[string]bool{"rbind": true, "rprivate": true, "ro": true}
	for _, opt := range options {
		flag, _ := opt.(string)
		if !expected[flag] {
			return errConfig
		}
		delete(expected, flag)
	}
	if len(expected) != 0 {
		return errConfig
	}
	return nil
}

func configAt(uid string) (string, error) {
	if !uidPattern.MatchString(uid) {
		return "", errConfig
	}
	root, err := os.OpenRoot("/var/lib/kubelet/pods")
	if err != nil {
		return "", err
	}
	defer root.Close()
	path := uid + "/" + configVolume
	for _, dir := range []string{uid, uid + "/volumes", uid + "/volumes/kubernetes.io~configmap", path} {
		info, err := root.Lstat(dir)
		if err != nil || !info.IsDir() {
			return "", errConfig
		}
	}
	mount, err := root.OpenRoot(path)
	if err != nil {
		return "", err
	}
	defer mount.Close()
	return configDigest(mount, 0, 0)
}

func generationKeys(root *os.Root) ([]string, error) {
	d, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer d.Close()
	names, err := d.Readdirnames(35)
	if err != nil || len(names) == 0 || len(names) > 34 {
		return nil, errConfig
	}
	slices.Sort(names)
	return names, nil
}

func configDigest(root *os.Root, uid, gid uint32) (string, error) {
	generation, err := root.Readlink("..data")
	if err != nil || !configGeneration.MatchString(generation) {
		return "", errConfig
	}
	parent, err := root.Lstat(generation)
	if err != nil || !parent.IsDir() {
		return "", errConfig
	}
	data, err := root.OpenRoot(generation)
	if err != nil {
		return "", err
	}
	defer data.Close()
	keys, err := generationKeys(data)
	if err != nil || len(keys) > 32 {
		return "", errConfig
	}
	top, err := generationKeys(root)
	if err != nil {
		return "", errConfig
	}
	expected := append(slices.Clone(keys), generation, "..data")
	slices.Sort(expected)
	if !slices.Equal(top, expected) {
		return "", errConfig
	}
	var manifest [][2]string
	var total int64
	for _, key := range keys {
		if !configKey.MatchString(key) {
			return "", errConfig
		}
		target, err := root.Readlink(key)
		if err != nil || target != "..data/"+key {
			return "", errConfig
		}
		info, err := data.Lstat(key)
		if err != nil || info.Mode() != 0444 || info.Size() < 0 || info.Size() > (1<<20)-total {
			return "", errConfig
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || stat.Uid != uid || stat.Gid != gid || stat.Nlink != 1 {
			return "", errConfig
		}
		total += info.Size()
		f, err := data.Open(key)
		if err != nil {
			return "", err
		}
		digest := sha256.New()
		size, readErr := io.Copy(digest, io.LimitReader(f, info.Size()+1))
		after, statErr := f.Stat()
		closeErr := f.Close()
		if readErr != nil || statErr != nil || closeErr != nil || size != info.Size() ||
			!os.SameFile(info, after) || info.Mode() != after.Mode() || !info.ModTime().Equal(after.ModTime()) {
			return "", errConfig
		}
		manifest = append(manifest, [2]string{key, fmt.Sprintf("%x", digest.Sum(nil))})
	}
	current, err := root.Readlink("..data")
	if err != nil || current != generation {
		return "", errConfig
	}
	check, err := root.Lstat(current)
	if err != nil || !os.SameFile(parent, check) || !parent.ModTime().Equal(check.ModTime()) {
		return "", errConfig
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}
