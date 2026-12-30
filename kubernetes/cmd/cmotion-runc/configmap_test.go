package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestConfigMount(t *testing.T) {
	dir := "/var/lib/kubelet/pods/" + srcUID + "/"
	mount := object{"type": "bind", "source": dir + configVolume, "destination": "/config", "options": []any{"ro", "rbind", "rprivate"}}
	if err := configMount(mount, dir); err != nil {
		t.Fatal(err)
	}
	for _, change := range []object{
		{"source": dir + "volumes/kubernetes.io~secret/settings"},
		{"source": dir + configVolume + "/../settings"},
		{"source": "/var/lib/kubelet/pods/" + dstUID + "/" + configVolume},
		{"destination": "/config/key"},
		{"options": []any{"rw", "rbind", "rprivate"}},
		{"options": []any{"ro", "rbind", "ro"}},
		{"options": []any{"ro", "rw", "rprivate", "rbind"}},
		{"options": []any{"ro", "rshared", "rbind"}},
		{"options": nil},
	} {
		for k, v := range change {
			original := mount[k]
			mount[k] = v
			if configMount(mount, dir) == nil {
				t.Fatal(change)
			}
			mount[k] = original
		}
	}
	p := profile{UID: dstUID, Container: "redis", ConfigDigest: cid}
	ticket := ticket{SourceUID: srcUID, Target: p}
	if err := ticket.validate(p); err != nil {
		t.Fatal(err)
	}
	p.ConfigDigest = ""
	if ticket.validate(p) == nil {
		t.Fatal("accepted missing configuration")
	}
}

func TestProjectedFiles(t *testing.T) {
	for _, mode := range []string{"valid", "unexpected-file", "wrong-owner", "missing-link", "changed-link", "nested", "extra-generation", "mode", "symlink", "hardlink", "oversize", "parent", "switch"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			name := "..2026_12_30_02_44_55.1234567980"
			generation := filepath.Join(root, name)
			must(os.Mkdir(generation, 0755))
			files := map[string]string{"redis.conf": "tcp-keepalive 39\n", "sample": "value"}
			for key, content := range files {
				file := filepath.Join(generation, key)
				must(os.WriteFile(file, []byte(content), 0444))
				must(os.Chmod(file, 0444))
				must(os.Symlink("..data/"+key, filepath.Join(root, key)))
			}
			target := filepath.Join(root, "..data")
			must(os.Symlink(name, target))
			key, payload := filepath.Join(root, "sample"), filepath.Join(generation, "sample")
			info, err := os.Stat(payload)
			must(err)
			stat := info.Sys().(*syscall.Stat_t)
			uid, gid := stat.Uid, stat.Gid
			switch mode {
			case "unexpected-file":
				must(os.WriteFile(filepath.Join(root, "extra"), nil, 0444))
			case "wrong-owner":
				uid++
			case "missing-link":
				must(os.Remove(key))
			case "changed-link":
				must(os.Remove(key))
				must(os.Symlink("..data/redis.conf", key))
			case "nested":
				must(os.Mkdir(filepath.Join(generation, "sub"), 0755))
			case "extra-generation":
				must(os.Mkdir(generation+"0", 0755))
			case "mode":
				must(os.Chmod(payload, 0644))
			case "symlink":
				must(os.Remove(payload))
				must(os.Symlink("redis.conf", payload))
			case "hardlink":
				must(os.Link(payload, filepath.Join(t.TempDir(), "alias")))
			case "oversize":
				must(os.Remove(payload))
				must(os.WriteFile(payload, make([]byte, 1<<20), 0444))
			case "parent":
				must(os.Remove(target))
				must(os.Symlink("../"+name, target))
			case "switch":
				must(os.Remove(target))
				must(os.Symlink(name+"1", target))
			}
			d, err := os.OpenRoot(root)
			must(err)
			defer d.Close()
			got, err := configDigest(d, uid, gid)
			if mode != "valid" {
				if err == nil || got != "" {
					t.Fatal("unqualified input accepted")
				}
				return
			}
			must(err)
			want := fmt.Sprintf(`[["redis.conf","%x"],["sample","%x"]]`, sha256.Sum256([]byte(files["redis.conf"])), sha256.Sum256([]byte("value")))
			if got != fmt.Sprintf("%x", sha256.Sum256([]byte(want))) {
				t.Fatal("unexpected digest")
			}
		})
	}
}
