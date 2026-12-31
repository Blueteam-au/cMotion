package localproof

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
)

// The same-PVC experiment is deliberately disjoint from the two-volume
// profile. Never infer permission to update affinity from a duplicate UID.
const (
	Catalog = "cmotion-catalog"
	Path    = "/var/lib/cmotion-replica/active"
	mark    = "cmotion.blueteam.au/local-handoff"
)

var ErrAffinity = errors.New("unexpected retained volume, affinity, version or handoff identity")

// Placement binds a private observation of the static lab PV. Stable covers
// the rest of the object including claimRef, labels, finalizers and status.
// A successful update must change both the placement and its marker.
type Placement struct {
	Volume  string `json:"volume"`
	Claim   string `json:"claim"`
	Version string `json:"version"`
	Node    string `json:"node"`
	Stable  string `json:"stable"`
	Marker  string `json:"marker,omitempty"`
}

func (p Placement) Valid() bool {
	return p.Volume != "" && p.Claim != "" && p.Volume != p.Claim && p.Version != "" &&
		(p.Node == "worker-a" || p.Node == "worker-b") && digest.MatchString(p.Stable) &&
		(p.Marker == "" || digest.MatchString(p.Marker))
}

func marker(tx string) string {
	b := sha256.Sum256([]byte("cmotion.blueteam.au/local-handoff/" + tx))
	return hex.EncodeToString(b[:])
}

func (p Placement) allows(tx, to string) bool {
	return p.Valid() && digest.MatchString(tx) && p.Marker != marker(tx) &&
		p.Node != to && (to == "worker-a" || to == "worker-b")
}

// Matches distinguishes a server dry run (unchanged version) from a fresh
// read after persistence. resourceVersion is opaque and cannot be ordered.
func (p Placement) Matches(next Placement, tx, to string, dry bool) bool {
	if !p.allows(tx, to) || !next.Valid() || (next.Version == p.Version) != dry {
		return false
	}
	p.Node, p.Marker, p.Version = to, marker(tx), next.Version
	return next == p
}

type object = map[string]any

func affinity(node string) object {
	term := object{"key": "kubernetes.io/hostname", "operator": "In", "values": []any{node}}
	return object{"required": object{"nodeSelectorTerms": []any{object{"matchExpressions": []any{term}}}}}
}

// ObservePV accepts only the disposable lab's single bound data volume.
// It expects the object directly from the API, without kubectl's display
// annotations. Do not persist the original PV in the transaction journal.
func ObservePV(raw json.RawMessage) (Placement, error) {
	var obj object
	var p Placement
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if len(raw) > 1<<20 || !json.Valid(raw) || d.Decode(&obj) != nil || obj["apiVersion"] != "v1" || obj["kind"] != "PersistentVolume" {
		return p, ErrAffinity
	}
	meta, _ := obj["metadata"].(object)
	spec, _ := obj["spec"].(object)
	status, _ := obj["status"].(object)
	link, _ := spec["claimRef"].(object)
	p.Volume, _ = meta["uid"].(string)
	p.Version, _ = meta["resourceVersion"].(string)
	p.Claim, _ = link["uid"].(string)
	if meta["name"] != Catalog || meta["namespace"] != nil || meta["deletionTimestamp"] != nil || meta["ownerReferences"] != nil ||
		link["namespace"] != "motion-runtime" || link["name"] != Catalog || status["phase"] != "Bound" ||
		spec["volumeMode"] != "Filesystem" || spec["persistentVolumeReclaimPolicy"] != "Retain" ||
		!reflect.DeepEqual(spec["local"], object{"path": Path}) || !reflect.DeepEqual(spec["accessModes"], []any{"ReadWriteOnce"}) ||
		!reflect.DeepEqual(spec["capacity"], object{"storage": "1Gi"}) {
		return Placement{}, ErrAffinity
	}
	for key, value := range spec {
		switch key {
		case "nodeAffinity", "claimRef", "persistentVolumeReclaimPolicy", "local", "accessModes", "volumeMode", "capacity":
		case "storageClassName":
			if value != "" {
				return Placement{}, ErrAffinity
			}
		default:
			return Placement{}, ErrAffinity
		}
	}
	for _, worker := range []string{"worker-a", "worker-b"} {
		if reflect.DeepEqual(spec["nodeAffinity"], affinity(worker)) {
			p.Node = worker
		}
	}
	if a, found := meta["annotations"]; found {
		notes, ok := a.(object)
		if !ok {
			return Placement{}, ErrAffinity
		}
		if v, exists := notes[mark]; exists {
			p.Marker, _ = v.(string)
			if p.Marker == "" {
				return Placement{}, ErrAffinity
			}
			delete(notes, mark)
		}
		if len(notes) == 0 {
			delete(meta, "annotations")
		}
	}
	delete(spec, "nodeAffinity")
	delete(meta, "resourceVersion")
	delete(meta, "generation")
	delete(meta, "managedFields")
	canonical, err := json.Marshal(obj)
	if err != nil {
		return Placement{}, ErrAffinity
	}
	p.Stable = Digest(canonical)
	if !p.Valid() {
		return Placement{}, ErrAffinity
	}
	return p, nil
}

// Patch returns a JSON Patch for one exact old version. Loss of the reply
// must be resolved with a fresh ObservePV and Matches, never a blind retry.
// Re-read the live object to distinguish absent and populated annotations.
func (p Placement) Patch(raw json.RawMessage, tx, to string) (json.RawMessage, error) {
	live, err := ObservePV(raw)
	if err != nil || live != p || !p.allows(tx, to) {
		return nil, ErrAffinity
	}
	var obj struct {
		Metadata struct{ Annotations map[string]string }
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, ErrAffinity
	}
	patch := []object{
		{"op": "test", "path": "/metadata/uid", "value": p.Volume},
		{"op": "test", "path": "/metadata/resourceVersion", "value": p.Version},
		{"op": "test", "path": "/spec/claimRef/uid", "value": p.Claim},
		{"op": "test", "path": "/spec/nodeAffinity", "value": affinity(p.Node)},
		{"op": "replace", "path": "/spec/nodeAffinity", "value": affinity(to)},
	}
	if obj.Metadata.Annotations == nil {
		patch = append(patch, object{"op": "add", "path": "/metadata/annotations", "value": object{mark: marker(tx)}})
	} else {
		patch = append(patch, object{"op": "add", "path": "/metadata/annotations/cmotion.blueteam.au~1local-handoff", "value": marker(tx)})
	}
	return json.Marshal(patch)
}
