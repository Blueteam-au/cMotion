package csifence

import (
	"strings"
	"testing"
)

func proofs() (Observation, Observation, Observation) {
	b := Binding{ClaimUID: "claim", VolumeUID: "volume", Driver: "csi.example", DriverUID: "driver", AccessMode: "ReadWriteOncePod",
		VolumeKey: strings.Repeat("1", 64), FilesystemID: "ext4-instance"}
	makeObservation := func(node, pod string, gen uint64) Observation {
		o := Observation{Binding: b, Registrations: map[string]string{"a": "one", "b": "two"},
			Consumers: []Consumer{{pod, node, node == ""}}, Attachments: []Attachment{}, Aliases: []string{},
			Mounts: []Mount{}, Provider: Provider{b.VolumeKey, node, gen, true}}
		if node != "" {
			o.Mounts = append(o.Mounts, Mount{pod, node})
			o.Attachments = append(o.Attachments, Attachment{"attached-" + node, node, true})
		}
		return o
	}
	return makeObservation("a", "old", 1), makeObservation("", "new", 2), makeObservation("b", "new", 3)
}

func TestExclusiveHandoff(t *testing.T) {
	initial, detached, target := proofs()
	if err := target.Reattached(&initial, &detached, "a", "b", "new"); err != nil {
		t.Fatal(err)
	}
	for _, o := range []*Observation{&initial, &detached, &target} {
		o.Binding.AccessMode = "ReadWriteOnce"
	}
	if err := target.Reattached(&initial, &detached, "a", "b", "new"); err != nil {
		t.Fatal(err)
	}
	if target.Reattached(nil, &detached, "a", "b", "new") == nil || target.Reattached(&initial, nil, "a", "b", "new") == nil ||
		(*Observation)(nil).Reattached(&initial, &detached, "a", "b", "new") == nil {
		t.Fatal("missing observation")
	}
}

func TestMissingOrCompetingEvidence(t *testing.T) {
	for name, edit := range map[string]func(*Observation){
		"claim":                      func(o *Observation) { o.Binding.ClaimUID = "replacement" },
		"volume":                     func(o *Observation) { o.Binding.VolumeUID = "other" },
		"mode":                       func(o *Observation) { o.Binding.AccessMode = "ReadWriteMany" },
		"changed file system":        func(o *Observation) { o.Binding.FilesystemID = "different" },
		"missing audit":              func(o *Observation) { o.Aliases = nil },
		"alias":                      func(o *Observation) { o.Aliases = []string{"alias"} },
		"missing mount list":         func(o *Observation) { o.Mounts = nil },
		"missing attachments":        func(o *Observation) { o.Attachments = nil },
		"missing consumer":           func(o *Observation) { o.Consumers = nil },
		"extra mount":                func(o *Observation) { o.Mounts = append(o.Mounts, Mount{"peer", "a"}) },
		"extra consumer":             func(o *Observation) { o.Consumers = append(o.Consumers, Consumer{"peer", "b", false}) },
		"extra attachment":           func(o *Observation) { o.Attachments = append(o.Attachments, Attachment{"extra", "b", true}) },
		"unverified":                 func(o *Observation) { o.Provider.Verified = false },
		"provider":                   func(o *Observation) { o.Provider.VolumeKey = "foreign" },
		"intervening change":         func(o *Observation) { o.Provider.Generation += 2 },
		"wrong provider owner":       func(o *Observation) { o.Provider.Owner = "other" },
		"registration changed":       func(o *Observation) { o.Registrations["a"] = "new" },
		"same node id":               func(o *Observation) { o.Registrations["a"] = "two" },
		"wrong pod":                  func(o *Observation) { o.Consumers[0].PodUID = "other" },
		"unexpected scheduling gate": func(o *Observation) { o.Consumers[0].Gated = !o.Consumers[0].Gated },
	} {
		for index := 0; index < 3; index++ {
			a, d, b := proofs()
			edit([]*Observation{&a, &d, &b}[index])
			if err := b.Reattached(&a, &d, "a", "b", "new"); err == nil {
				t.Errorf("accepted %s at %d", name, index)
			}
		}
	}
	a, d, b := proofs()
	b.Attachments[0].UID = a.Attachments[0].UID
	if b.Reattached(&a, &d, "a", "b", "new") == nil {
		t.Fatal("replayed attachment")
	}
	b.Attachments[0] = Attachment{"new", "b", false}
	if b.Reattached(&a, &d, "a", "b", "new") == nil {
		t.Fatal("deleting or unhealthy attachment")
	}
}

func TestStagedHandoffRequiresExplicitReleaseOnBothWorkers(t *testing.T) {
	initial, detached, target := proofs()
	valid := func() bool { return target.Reattached(&initial, &detached, "a", "b", "new") == nil }
	key := strings.Repeat("2", 64)
	initial.Stage = &Stage{key, "a"}
	if valid() {
		t.Fatal("stage on direct driver")
	}
	observations := []*Observation{&initial, &detached, &target}
	for _, o := range observations {
		o.Binding.StageKey = key
		o.Stage = &Stage{key, o.Provider.Owner}
	}
	if !valid() {
		t.Fatal("complete staging lifecycle rejected")
	}
	for _, o := range observations {
		old := o.Stage
		for _, bad := range []*Stage{nil, {strings.Repeat("4", 64), old.Node}, {key, "foreign"}, {key, map[string]string{"a": "", "b": "", "": "a"}[old.Node]}} {
			o.Stage = bad
			if valid() {
				t.Fatal("missing, foreign or stale staging record", old, bad)
			}
		}
		o.Stage = old
	}
}

func TestPublisherMustFollowClaimant(t *testing.T) {
	a, d, b := proofs()
	a.ClaimantUID = "old"
	if b.Reattached(&a, &d, "a", "b", "new") == nil {
		t.Fatal("lost claimant")
	}
	b.ClaimantUID = "old"
	if b.Reattached(&a, &d, "a", "b", "new") == nil {
		t.Fatal("reused source claimant")
	}
	b.ClaimantUID = "new"
	if err := b.Reattached(&a, &d, "a", "b", "new"); err != nil {
		t.Fatal(err)
	}
	d.ClaimantUID = "old"
	if b.Reattached(&a, &d, "a", "b", "new") == nil {
		t.Fatal("dangling claimant at detach")
	}
}
