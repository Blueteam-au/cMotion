package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMemberReservations(t *testing.T) {
	mk := func(name string) ticket {
		p := profile{Pod: "copy", UID: dstUID, Container: name, Image: "example/" + name + "@sha256:" + cid, Digest: cid}
		return ticket{SourceUID: srcUID, Target: p}
	}
	a, b := mk("memcached"), mk("redis")
	makeSpec := func(name string) spec {
		return spec{uid: dstUID, name: "copy", annotations: object{cri + "container-name": name}}
	}
	for _, layout := range []string{"regular", "sidecar"} {
		data, _ := json.Marshal(reservation{Layout: layout, Tickets: []ticket{a, b}})
		for i, expected := range []ticket{a, b} {
			s := makeSpec(expected.Target.Container)
			r, err := s.reservation(data)
			if err != nil {
				t.Fatal(err)
			}
			s.group = r
			got, err := s.ticket()
			if err != nil || got != expected || filepath.Base(s.dir()) != []string{"first", "second"}[i] {
				t.Fatal(got, err, s.dir())
			}
		}
		if _, err := makeSpec("other").reservation(data); err == nil {
			t.Fatal("accepted member outside reservation")
		}
	}
	for _, change := range []func(*reservation){
		func(r *reservation) { r.Layout = "init" }, func(r *reservation) { r.Tickets = r.Tickets[:1] },
		func(r *reservation) { r.Tickets = append(r.Tickets, b) }, func(r *reservation) { r.Tickets[1] = a },
		func(r *reservation) { r.Tickets[1].Target.CSI = true }, func(r *reservation) { r.Tickets[1].Target.UID = srcUID },
		func(r *reservation) { r.Tickets[1].Target.Container = "../first" }, func(r *reservation) { r.Tickets[0].Target.Digest = "" },
		func(r *reservation) { r.Tickets[0].SessionIP = "10.80.2.21" }, func(r *reservation) { r.Tickets[0].Target.Pod = "other" },
	} {
		r := reservation{Layout: "sidecar", Tickets: []ticket{a, b}}
		change(&r)
		data, _ := json.Marshal(r)
		if _, err := makeSpec("memcached").reservation(data); err == nil {
			t.Fatal("accepted incompatible Pod", r)
		}
	}
}

func TestMemberStartOrder(t *testing.T) {
	root := t.TempDir()
	first, second := reservation{slot: "first"}, reservation{slot: "second"}
	if err := os.MkdirAll(filepath.Join(root, "first", "claimed"), 0700); err != nil {
		t.Fatal(err)
	}
	images := filepath.Join(root, "second", "images")
	if err := os.MkdirAll(images, 0700); err != nil {
		t.Fatal(err)
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(os.WriteFile(filepath.Join(images, "inventory.img"), []byte("sealed"), 0600))
	seal := filepath.Join(root, "second", "digest")
	check(os.WriteFile(seal, []byte("changed"), 0600))
	if first.ready(root, cid) == nil || second.ready(root, cid) == nil {
		t.Fatal("accepted incomplete group")
	}
	actual, err := digest(images)
	check(err)
	check(os.WriteFile(seal, []byte(actual), 0600))
	check(first.ready(root, cid))
	if second.ready(root, cid) == nil {
		t.Fatal("second started before first")
	}
	check(os.Mkdir(filepath.Join(root, "first", "started"), 0700))
	if second.ready(root, strings.Repeat("7", 64)) == nil {
		t.Fatal("different sandbox")
	}
	check(second.ready(root, cid))
}
