// Package cristatus defines the allowlisted observations shared by the
// optional CRI client, the OCI adapter and the decision journal. Keep the
// runtime's verbose, potentially sensitive output out of all three.
package cristatus

import (
	"net/netip"
	"regexp"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

// Identity fields must remain equal between samples from one task.
// Nanosecond timestamps use decimal strings to survive JSON consumers.
type Identity struct {
	UID            string `json:"uid"`
	Namespace      string `json:"namespace"`
	Name           string `json:"name"`
	Container      string `json:"container"`
	ID             string `json:"id"`
	PID            int    `json:"pid"`
	StartedAt      int64  `json:"startedAt,string"`
	Attempt        uint32 `json:"attempt"`
	Image          string `json:"image"`
	Sandbox        string `json:"sandbox"`
	SandboxAttempt uint32 `json:"sandboxAttempt"`
	IP             string `json:"ip"`
	Handler        string `json:"handler"`
	RuntimeVersion string `json:"runtimeVersion"`
	RuntimeType    string `json:"runtimeType"`
}

// Receipt is value-comparable. No annotations, environment,
// arbitrary runtime properties, labels or commands may cross this boundary.
type Receipt struct {
	Identity
	CPUNs       int64             `json:"cpuNs"`
	MemoryBytes int64             `json:"memoryBytes"`
	OCI         ocistatus.Receipt `json:"oci,omitzero"`
}

var (
	uid     = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
	id      = regexp.MustCompile("^[0-9a-f]{64}$")
	digest  = regexp.MustCompile("^([a-z0-9./_:-]+@)?sha256:[0-9a-f]{64}$")
	label   = regexp.MustCompile("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
	name    = regexp.MustCompile("^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$")
	version = regexp.MustCompile("^v?[0-9]+[.][0-9]+[.][0-9]+([+-][A-Za-z0-9._+-]{1,64})?$")
)

func Target(podUID, containerID string) bool {
	return uid.MatchString(podUID) && id.MatchString(containerID)
}

func (i Identity) Valid() bool {
	ip, err := netip.ParseAddr(i.IP)
	return err == nil && ip.Zone() == "" && ip.IsGlobalUnicast() && i.StartedAt > 0 && i.PID > 1 &&
		Target(i.UID, i.ID) && id.MatchString(i.Sandbox) && i.Sandbox != i.ID && label.MatchString(i.Namespace) &&
		name.MatchString(i.Name) && label.MatchString(i.Container) && digest.MatchString(i.Image) &&
		(i.Handler == "" || label.MatchString(i.Handler)) && version.MatchString(i.RuntimeVersion) &&
		i.RuntimeType == "io.containerd.runc.v2"
}

func (i Identity) Target() ocistatus.Target {
	return ocistatus.Target{PID: i.PID, UID: i.UID, ID: i.ID, Namespace: i.Namespace, Name: i.Name, Container: i.Container, Sandbox: i.Sandbox, Image: i.Image, StartedAt: i.StartedAt}
}

func (r Receipt) Valid() bool {
	return r.Identity.Valid() && r.CPUNs >= 0 && r.MemoryBytes >= 0 &&
		(r.OCI == (ocistatus.Receipt{}) || r.OCI.Valid(r.Target()))
}
