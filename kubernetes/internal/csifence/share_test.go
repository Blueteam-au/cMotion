package csifence

import (
	"strings"
	"testing"
)

func shares() [4]*Share {
	var steps [4]*Share
	for i := range steps {
		pub, _, _ := proofs()
		pub.Binding.FilesystemID = strings.Repeat("a", 64)
		s := &Share{Binding: pub.Binding, NonAttaching: true, Verified: true, Registrations: pub.Registrations,
			Backend: strings.Repeat("b", 64), Epoch: strings.Repeat("c", 64),
			Aliases: []string{}, Access: []string{}, Attachments: []Attachment{}, Mounts: []Mount{}, Consumers: []Consumer{{"new", "", true}}}
		if i >= 2 {
			s.Epoch = strings.Repeat("d", 64)
			s.Access = []string{"b"}
		}
		if i == 0 {
			s.Access = []string{"a"}
			s.Mounts = pub.Mounts
			s.Consumers = pub.Consumers
		}
		if i == 3 {
			s.Mounts = []Mount{{"new", "b"}}
			s.Consumers = []Consumer{{"new", "b", false}}
		}
		steps[i] = s
	}
	return steps
}

func TestExportHandoff(t *testing.T) {
	check := func(x [4]*Share) error {
		return x[3].Republished(x[0], x[1], x[2], "a", "b", "new")
	}
	for _, mode := range []string{"ReadWriteOnce", "ReadWriteOncePod", "ReadWriteMany"} {
		x := shares()
		for _, s := range x {
			s.Binding.AccessMode = mode
		}
		if err := check(x); err != nil {
			t.Fatal(mode, err)
		}
	}
	for i := 0; i < 4; i++ {
		x := shares()
		x[i] = nil
		if check(x) == nil {
			t.Fatal("missing transition", i)
		}
		for _, mutate := range []func(*Share){
			func(s *Share) { s.Backend = strings.Repeat("e", 64) },
			func(s *Share) { s.Binding.VolumeUID = "other" },
			func(s *Share) { s.Epoch = strings.Repeat("e", 64) },
			func(s *Share) { s.Binding.FilesystemID = strings.Repeat("e", 64) },
			func(s *Share) { s.Registrations["a"] = "other" },
			func(s *Share) { s.NonAttaching = false },
			func(s *Share) { s.Verified = false },
			func(s *Share) { s.Mounts = nil },
			func(s *Share) { s.Mounts = append(s.Mounts, Mount{"foreign", "a"}) },
			func(s *Share) { s.Consumers = append(s.Consumers, Consumer{"foreign", "a", false}) },
			func(s *Share) { s.Aliases = []string{"other"} },
			func(s *Share) { s.Attachments = nil },
			func(s *Share) { s.Attachments = []Attachment{{"unexpected", "a", true}} },
			func(s *Share) { s.Access = nil },
			func(s *Share) { s.Access = append(s.Access, "a") },
		} {
			x = shares()
			mutate(x[i])
			if check(x) == nil {
				t.Fatal("changed share accepted", i)
			}
		}
	}
	x := shares()
	x[2].Epoch = x[0].Epoch
	x[3].Epoch = x[0].Epoch
	if check(x) == nil {
		t.Fatal("old provider session reused")
	}
	x = shares()
	x[2].Consumers[0].Gated = false
	if check(x) == nil {
		t.Fatal("scheduled before grant")
	}
}
