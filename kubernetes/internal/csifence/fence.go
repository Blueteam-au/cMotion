// Package csifence checks evidence supplied by a trusted coordinator and
// a qualified storage provider. It never forces a detach. A Kubernetes
// VolumeAttachment alone cannot prove single-writer ownership.
package csifence

import (
	"errors"
	"regexp"
)

// Binding is independent of the worker. VolumeKey is a private fingerprint
// of a provider volume identity. Do not store raw volume handles here.
type Binding struct {
	ClaimUID, VolumeUID, Driver, DriverUID, AccessMode, VolumeKey, FilesystemID string
	// A non-empty key binds the driver's global staging path throughout
	// detach and reattach. No provider identifiers are retained in the path key.
	StageKey string `json:",omitempty"`
}

type Consumer struct {
	PodUID, Node string
	Gated        bool
}

type Attachment struct {
	UID, Node string
	Healthy   bool
}

type Mount struct{ PodUID, Node string }

// A staged filesystem needs an explicit observation even between workers.
// An empty Node records that neither worker has this stage.
type Stage struct{ Key, Node string }

// Provider is an independent observation of the medium. A verified empty
// owner means exclusive access was revoked on every worker. Generation is
// monotonically increased on every change of attachment by this provider.
type Provider struct {
	VolumeKey, Owner string
	Generation       uint64
	Verified         bool
}

// Every collection is required, including a positive observation of an
// empty list. Platforms without an independently verifiable backend fence
// are outside this protocol.
type Observation struct {
	// Optional private-driver proof that the immutable controller
	// publish context and the actual Pod mount select the same UID.
	ClaimantUID   string `json:",omitempty"`
	Binding       Binding
	Consumers     []Consumer
	Attachments   []Attachment
	Mounts        []Mount
	Stage         *Stage `json:",omitempty"`
	Provider      Provider
	Aliases       []string
	Registrations map[string]string // worker name -> unique CSI node identity
}

var keyPattern = regexp.MustCompile("^[0-9a-f]{64}$")

func (o *Observation) validate(b Binding, from, to string) error {
	if o == nil || o.Binding != b || b.ClaimUID == "" || b.VolumeUID == "" || b.Driver == "" ||
		b.DriverUID == "" || !keyPattern.MatchString(b.VolumeKey) || b.FilesystemID == "" ||
		b.AccessMode != "ReadWriteOnce" && b.AccessMode != "ReadWriteOncePod" {
		return errors.New("unverified CSI volume or filesystem identity")
	}
	if from == "" || to == "" || from == to || o.Registrations[from] == "" || o.Registrations[to] == "" ||
		o.Registrations[from] == o.Registrations[to] || len(o.Registrations) != 2 {
		return errors.New("incompatible CSI worker registration")
	}
	if b.StageKey == "" {
		if o.Stage != nil {
			return errors.New("unexpected CSI staging mount")
		}
	} else if !keyPattern.MatchString(b.StageKey) || o.Stage == nil || o.Stage.Key != b.StageKey || o.Stage.Node != o.Provider.Owner {
		return errors.New("unverified CSI staging mount or release")
	}
	if !o.Provider.Verified || o.Provider.VolumeKey != b.VolumeKey || o.Provider.Generation == 0 ||
		o.Aliases == nil || len(o.Aliases) != 0 || len(o.Consumers) != 1 || o.Attachments == nil || o.Mounts == nil {
		return errors.New("missing provider evidence, competing consumers or incomplete mount inventory")
	}
	return nil
}

// Published requires one healthy attachment, one consumer and the exact
// kubelet mount. The provider must independently identify the same owner.
func (o *Observation) Published(b Binding, node, other, pod string) error {
	if err := o.validate(b, node, other); err != nil {
		return err
	}
	if pod == "" || o.ClaimantUID != "" && o.ClaimantUID != pod || o.Consumers[0] != (Consumer{pod, node, false}) || o.Provider.Owner != node ||
		len(o.Mounts) != 1 || o.Mounts[0] != (Mount{pod, node}) || len(o.Attachments) != 1 ||
		o.Attachments[0].Node != node || !o.Attachments[0].Healthy || o.Attachments[0].UID == "" {
		return errors.New("unconfirmed exclusive CSI publication")
	}
	return nil
}

// Detached verifies a clean release with only an unscheduled, gated Pod
// waiting. No unseen provider handoff is permitted between observations.
func (o *Observation) Detached(old *Observation, from, to, pod string) error {
	if old == nil || len(old.Consumers) != 1 || old.Published(old.Binding, from, to, old.Consumers[0].PodUID) != nil {
		return errors.New("missing verified source publication")
	}
	if err := o.validate(old.Binding, from, to); err != nil {
		return err
	}
	if pod == "" || o.ClaimantUID != "" || pod == old.Consumers[0].PodUID || o.Consumers[0] != (Consumer{pod, "", true}) ||
		len(o.Attachments) != 0 || len(o.Mounts) != 0 || o.Provider.Owner != "" ||
		o.Provider.Generation != old.Provider.Generation+1 || !sameNodes(o, old, from, to) {
		return errors.New("old writer, mount or attachment still present, or detach history changed")
	}
	return nil
}

func sameNodes(a, b *Observation, from, to string) bool {
	return a.Registrations[from] == b.Registrations[from] && a.Registrations[to] == b.Registrations[to]
}

// Reattached requires a fresh attachment for the original gated candidate.
func (o *Observation) Reattached(old, detached *Observation, from, to, pod string) error {
	if err := detached.Detached(old, from, to, pod); err != nil {
		return err
	}
	if err := o.Published(old.Binding, to, from, pod); err != nil {
		return err
	}
	if (old.ClaimantUID == "") != (o.ClaimantUID == "") || o.Provider.Generation != detached.Provider.Generation+1 || !sameNodes(o, old, from, to) ||
		o.Attachments[0].UID == old.Attachments[0].UID {
		return errors.New("unverified CSI reattachment history")
	}
	return nil
}
