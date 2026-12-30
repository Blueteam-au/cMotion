package ocistatus

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Facts are safe to include in the user's workload plan. The private
// receipt also contains comparison keys. None of them is a signature.
type Facts struct {
	ExecutionLayout bool   `json:"executionLayout,omitempty"`
	ImageSource     string `json:"imageSource"`
	CgroupDriver    string `json:"cgroupDriver"`
	QoS             string `json:"qos"`
	SandboxLayout   bool   `json:"sandboxLayout"`
	NonRoot         bool   `json:"nonRoot"`
	ReadOnlyRoot    bool   `json:"readOnlyRoot"`
	NoNewPrivileges bool   `json:"noNewPrivileges"`
	NoCapabilities  bool   `json:"noCapabilities"`
	Terminal        bool   `json:"terminal"`
	Hooks           bool   `json:"hooks"`
	Devices         bool   `json:"devices"`
	IDMappings      bool   `json:"idMappings"`
	Seccomp         bool   `json:"seccomp"`
	AppArmor        bool   `json:"appArmor"`
	SELinux         bool   `json:"selinux"`
	SystemMounts    int    `json:"systemMounts"`
	SandboxMounts   int    `json:"sandboxMounts"`
	VolumeMounts    int    `json:"volumeMounts"`
	OtherMounts     int    `json:"otherMounts"`
}

// Target binds the observation to one specific task, including its CRI
// start, sandbox and image. Never store the OCI spec or a digest of it.
type Target struct {
	PID                                                 int `json:",omitempty"`
	UID, ID, Namespace, Name, Container, Sandbox, Image string
	StartedAt                                           int64
}

type Receipt struct {
	Facts
	ExecutionKey string `json:"executionKey,omitempty"`
	ObservedAtMS int64  `json:"observedAtMs"`
	ImageKey     string `json:"imageKey"`
	AccountKey   string `json:"accountKey"`
	NamespaceKey string `json:"namespaceKey"`
	MountKey     string `json:"mountKey"`
	Checksum     string `json:"checksum"`
}

func key(v ...any) string {
	raw, _ := json.Marshal(v)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func ImageKey(name string) string      { return key("image", name) }
func AccountKey(uid, gid int64) string { return key("account", uid, gid) }

func (r Receipt) checksum(t Target) string {
	r.Checksum = ""
	// The original OCI-only receipt did not include the host PID.
	// Require it only for a live process observation.
	if !r.ExecutionLayout {
		t.PID = 0
	}
	return key("oci-v1", t, r)
}

func (r Receipt) Valid(t Target) bool {
	driver := r.CgroupDriver == "unknown" && r.QoS == "" ||
		(r.CgroupDriver == "systemd" || r.CgroupDriver == "cgroupfs") && slices.Contains([]string{"Burstable", "Guaranteed", "BestEffort"}, r.QoS)
	return (r.ExecutionLayout && t.PID > 1 && idPattern.MatchString(r.ExecutionKey) || !r.ExecutionLayout && r.ExecutionKey == "") &&
		driver && slices.Contains([]string{"digest", "tag", "unverified"}, r.ImageSource) &&
		r.ObservedAtMS > 0 && r.SystemMounts >= 0 && r.SystemMounts <= 6 && r.SandboxMounts >= 0 && r.SandboxMounts <= 5 &&
		r.VolumeMounts >= 0 && r.OtherMounts >= 0 && idPattern.MatchString(r.ImageKey) && idPattern.MatchString(r.AccountKey) &&
		idPattern.MatchString(r.MountKey) && (r.SandboxLayout && idPattern.MatchString(r.NamespaceKey) || !r.SandboxLayout && r.NamespaceKey == "") &&
		r.Checksum == r.checksum(t)
}

// WithExecution binds a private Linux layout observation to the same
// container and OCI observation. The public projection carries one bool.
func (r Receipt) WithExecution(t Target, digest string) (Receipt, error) {
	if !r.Valid(t) || t.PID < 2 || r.ExecutionLayout || !idPattern.MatchString(digest) {
		return Receipt{}, errSpec
	}
	r.ExecutionLayout = true
	r.ExecutionKey = digest
	r.Checksum = r.checksum(t)
	return r, nil
}

func (r Receipt) Fresh(now time.Time) bool {
	return r.ObservedAtMS >= now.Add(-2*time.Minute).UnixMilli() && r.ObservedAtMS <= now.Add(5*time.Second).UnixMilli()
}

var errSpec = errors.New("stored containerd OCI spec missing, incomplete or inconsistent with CRI")

// Require all observations, including false and zero values. The worker
// writes keys in canonical order. Whitespace can change during transport.
func (r *Receipt) UnmarshalJSON(data []byte) error {
	type wire Receipt
	var out wire
	var compact bytes.Buffer
	if json.Unmarshal(data, &out) != nil || json.Compact(&compact, data) != nil {
		return errSpec
	}
	expected, err := json.Marshal(out)
	if err != nil || !bytes.Equal(expected, compact.Bytes()) {
		return errSpec
	}
	*r = Receipt(out)
	return nil
}
