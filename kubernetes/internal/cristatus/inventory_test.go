package cristatus

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNodeInventoryEncoding(t *testing.T) {
	now := time.Now()
	node := "worker-02"
	worker := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	boot := "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	objects := Objects{Sandboxes: []SandboxRef{}, Containers: []ContainerRef{}}
	read := func(data []byte) bool {
		got, err := ReadInventory(bytes.NewReader(data))
		return err == nil && got.Matches(node, worker, boot, "containerd://v2.1.4", now)
	}
	r, err := NewInventory(node, worker, boot, "2.1.4", objects, now)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(r)
	if !read(raw) {
		t.Fatal("empty node can have a valid inventory")
	}
	for _, bad := range []string{
		strings.Replace(string(raw), `"sandboxes":[]`, `"sandboxes":null`, 1),
		strings.Replace(string(raw), `"containers":[]`, `"containers":[],"containers":[]`, 1),
		strings.Replace(string(raw), `"containers"`, `"Containers"`, 1),
		strings.Replace(string(raw), `"containers":[],`, "", 1),
		string(raw) + string(raw), string(raw) + "x",
	} {
		if read([]byte(bad)) {
			t.Fatal("invalid wire input")
		}
	}
	for _, changed := range []struct {
		name, uid, boot, version string
		age                      time.Duration
	}{
		{"other", worker, boot, "containerd://v2.1.4", 0},
		{node, boot, boot, "containerd://v2.1.4", 0},
		{node, worker, worker, "containerd://v2.1.4", 0},
		{node, worker, boot, "containerd://v2.1.3", 0},
		{node, worker, boot, "cri-o://2.1.4", 0},
		{node, worker, boot, "containerd://2.1.4", 31 * time.Second},
		{node, worker, boot, "containerd://2.1.4", -6 * time.Second},
	} {
		if r.Matches(changed.name, changed.uid, changed.boot, changed.version, now.Add(changed.age)) {
			t.Fatal(changed)
		}
	}
	box := SandboxRef{ID: strings.Repeat("a", 64), Pod: strings.Repeat("b", 64), Ready: true}
	task := ContainerRef{ID: strings.Repeat("c", 64), Pod: box.Pod, Sandbox: box.ID, Container: ContainerKey("db"), State: "running"}
	for _, invalid := range []Objects{
		{}, {Sandboxes: []SandboxRef{box, box}, Containers: []ContainerRef{task}},
		{Sandboxes: []SandboxRef{box}, Containers: []ContainerRef{task, task}},
		{Sandboxes: []SandboxRef{box}, Containers: []ContainerRef{{}}},
		{Sandboxes: []SandboxRef{box}, Containers: nil},
	} {
		if _, err := NewInventory(node, worker, boot, "2.1.4", invalid, now); err == nil {
			t.Fatal("unexpected inventory acceptance")
		}
	}
	r.Sandboxes = append(r.Sandboxes, box)
	data, _ := json.Marshal(r)
	if read(data) {
		t.Fatal("changed inventory accepted with the old checksum")
	}
}
