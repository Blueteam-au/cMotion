package cristatus

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/observation"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

// Inventory is a compact comparison of two unfiltered CRI lists. Keys
// replace raw sandbox and container identifiers and workload labels. A
// checksum can detect accidental truncation, never attest a worker.
type Inventory struct {
	Schema         string `json:"schema"`
	Node           string `json:"node"`
	UID            string `json:"uid"`
	Boot           string `json:"boot"`
	RuntimeVersion string `json:"runtimeVersion"`
	ObservedAtMS   int64  `json:"observedAtMs"`
	Objects
	Checksum string `json:"checksum"`
}

type Objects struct {
	Sandboxes  []SandboxRef   `json:"sandboxes"`
	Containers []ContainerRef `json:"containers"`
}

type SandboxRef struct {
	ID      string `json:"id"`
	Pod     string `json:"pod"`
	Attempt uint32 `json:"attempt"`
	Ready   bool   `json:"ready"`
}

type ContainerRef struct {
	ID        string `json:"id"`
	Pod       string `json:"pod"`
	Sandbox   string `json:"sandbox"`
	Container string `json:"container"`
	Attempt   uint32 `json:"attempt"`
	State     string `json:"state"`
}

const inventorySchema = "cmotion.runtime.v1"

var ErrInventory = errors.New("invalid, incomplete or ambiguous source runtime inventory")

func InventoryWorker(node, nodeUID string) bool {
	return observation.Name(node) && uid.MatchString(nodeUID)
}

func PodKey(podUID, namespace, pod string) string {
	if !uid.MatchString(podUID) || !label.MatchString(namespace) || !observation.Name(pod) {
		return ""
	}
	return workerstatus.Hash("pod", podUID+"\x00"+namespace+"\x00"+pod)
}

func ContainerKey(container string) string {
	if !label.MatchString(container) {
		return ""
	}
	return workerstatus.Hash("container", container)
}

func RuntimeKey(runtimeID string) string {
	if !id.MatchString(runtimeID) {
		return ""
	}
	return workerstatus.Hash("runtime-id", runtimeID)
}

func (r Inventory) checksum() string {
	r.Checksum = ""
	b, _ := json.Marshal(r)
	return workerstatus.Hash(inventorySchema, string(b))
}

func (r Inventory) valid() bool {
	if r.Schema != inventorySchema || !InventoryWorker(r.Node, r.UID) || !id.MatchString(r.Boot) ||
		!version.MatchString(r.RuntimeVersion) || r.ObservedAtMS < 1 ||
		r.Sandboxes == nil || len(r.Sandboxes) > 4096 || r.Containers == nil || len(r.Containers) > 16384 {
		return false
	}
	boxes := make(map[string]bool, len(r.Sandboxes))
	last := ""
	for _, s := range r.Sandboxes {
		if !id.MatchString(s.ID) || !id.MatchString(s.Pod) || s.ID <= last {
			return false
		}
		last, boxes[s.ID] = s.ID, true
	}
	last = ""
	for _, c := range r.Containers {
		// Keep orphaned containers. A missing sandbox is an important
		// finding when comparing this inventory with the API.
		if !id.MatchString(c.ID) || !id.MatchString(c.Pod) || !id.MatchString(c.Container) ||
			!id.MatchString(c.Sandbox) || c.ID == c.Sandbox || c.ID <= last || boxes[c.ID] {
			return false
		}
		switch c.State {
		case "created", "running", "exited", "unknown":
		default:
			return false
		}
		last = c.ID
	}
	return r.Checksum == r.checksum()
}

func NewInventory(node, nodeUID, boot, runtime string, objects Objects, now time.Time) (Inventory, error) {
	r := Inventory{Schema: inventorySchema, Node: node, UID: nodeUID, Boot: workerstatus.Hash("boot", boot),
		RuntimeVersion: runtime, Objects: objects, ObservedAtMS: now.UnixMilli()}
	r.Checksum = r.checksum()
	if !uid.MatchString(boot) || !r.valid() {
		return Inventory{}, ErrInventory
	}
	return r, nil
}

func (r Inventory) Matches(node, nodeUID, boot, runtime string, now time.Time) bool {
	v, ok := strings.CutPrefix(runtime, "containerd://")
	return ok && strings.TrimPrefix(v, "v") == strings.TrimPrefix(r.RuntimeVersion, "v") &&
		r.Node == node && r.UID == nodeUID && uid.MatchString(boot) && r.Boot == workerstatus.Hash("boot", boot) &&
		r.ObservedAtMS >= now.Add(-30*time.Second).UnixMilli() && r.ObservedAtMS <= now.Add(5*time.Second).UnixMilli() && r.valid()
}

func ReadInventory(src io.Reader) (*Inventory, error) {
	rows, err := observation.Read(src, 8<<20, ErrInventory, func(r Inventory) (int, bool) { return 0, r.valid() })
	if err != nil || len(rows) != 1 {
		return nil, ErrInventory
	}
	return &rows[0], nil
}
