package main

import (
	"reflect"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

// A deleted and recreated immutable object can have identical bytes and
// a different UID. Require both API identity and the on-node digest.
type configuration struct {
	UID, Version, Digest string
	Files                int
	Immutable            bool
}

func (s state) validConfig() bool {
	c := s.OriginalConfig
	if c == nil {
		return s.Profile.ConfigDigest == ""
	}
	return c.UID != "" && c.Version != "" && c.Immutable && c.Files > 0 && c.Files <= 32 &&
		txID.MatchString(c.Digest) && c.Digest == s.Profile.ConfigDigest && s.Source.Container == "redis" &&
		!s.DirectTCP && s.Group == nil && s.SourceRuntime.Tree == (tasktree.Receipt{})
}

func (s state) sealedConfig() bool {
	return s.validConfig() && reflect.DeepEqual(s.FreezingConfig, s.OriginalConfig) &&
		reflect.DeepEqual(s.ReservedConfig, s.OriginalConfig) && reflect.DeepEqual(s.RestoreConfig, s.OriginalConfig)
}

// Reservations precede freezing for standalone memory moves. Controllers
// reserve after eviction. Both receipts are mandatory before restoring.
func (s state) preservesConfig(n state) bool {
	same := func(phase string, old, next *configuration) bool {
		if n.Phase == phase {
			return old == nil && reflect.DeepEqual(next, s.OriginalConfig)
		}
		return reflect.DeepEqual(old, next)
	}
	return n.validConfig() && reflect.DeepEqual(s.OriginalConfig, n.OriginalConfig) &&
		same("Freezing", s.FreezingConfig, n.FreezingConfig) &&
		same("Reserved", s.ReservedConfig, n.ReservedConfig) &&
		same("Restoring", s.RestoreConfig, n.RestoreConfig) &&
		(n.Phase != "Restoring" || n.sealedConfig()) &&
		same("Commit", s.VerifiedConfig, n.VerifiedConfig) &&
		same("Publishing", s.PublishingConfig, n.PublishingConfig) &&
		same("RollingBack", s.RollbackConfig, n.RollbackConfig)
}

func (o owner) matchesInputs(p plan.PodPlan) bool {
	if o.Config == nil {
		return len(p.FileInputs) == 0
	}
	return len(p.FileInputs) == 1 && p.FileInputs[0] == (plan.FileInput{
		Volume: "settings", Kind: "ConfigMap", Mounts: 1, ReadOnlyMounts: 1,
	})
}
