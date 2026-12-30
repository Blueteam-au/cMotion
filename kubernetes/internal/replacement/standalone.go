// Package replacement builds and compares an unbound, gated standalone
// Pod. It has no API credentials, persistence, or authority to create Pods.
package replacement

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

const (
	Route    = "cmotion.blueteam.au/route"
	Hostname = "kubernetes.io/hostname"
	Gate     = "cmotion.blueteam.au/staged"
	Verified = "cmotion.blueteam.au/Verified"
)

var (
	label       = regexp.MustCompile("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
	candidate   = regexp.MustCompile("^copy-[0-9a-f]{12}$")
	ErrIdentity = errors.New("standalone Pod identity or running image changed")
	ErrProfile  = errors.New("requires one storage-free standalone container with a compatible hostname, scheduler and gates")
)

func CandidateName(name string) bool { return candidate.MatchString(name) }

type Source struct {
	Name, Namespace, UID, Version, Node string
	Container, Image, RestartPolicy     string
}

type Comparison struct {
	Identity    bool `json:"identityMatch"`
	Labels      bool `json:"labelsMatch"`
	Annotations bool `json:"annotationsMatch"`
	Spec        bool `json:"specMatch"`
}

func (c Comparison) Matches() bool {
	return c.Identity && c.Labels && c.Annotations && c.Spec
}

type object = map[string]any

// Keep the full API object private and preserve numbers without rounding.
// The caller supplies only objects serialized by the Kubernetes API.
type Candidate struct {
	request   object
	sourceUID string
}

func decode(raw json.RawMessage) (object, object, bool) {
	var obj object
	if len(raw) > 2<<20 || !json.Valid(raw) {
		return nil, nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&obj) != nil || obj["apiVersion"] != "v1" || obj["kind"] != "Pod" {
		return nil, nil, false
	}
	meta, _ := obj["metadata"].(object)
	spec, _ := obj["spec"].(object)
	return meta, spec, meta != nil && spec != nil
}

func absent(obj object, keys ...string) bool {
	for _, k := range keys {
		if obj[k] != nil {
			return false
		}
	}
	return true
}

func standalone(meta object) bool {
	return absent(meta, "ownerReferences", "finalizers", "deletionTimestamp", "deletionGracePeriodSeconds", "generateName")
}

// Build reconstructs the entire Pod spec, preserving application fields,
// placement rules and effective hostname. Only a prior cMotion pin may be
// retargeted. A user-specified selector cannot be relaxed.
func Build(raw json.RawMessage, s Source, target, name string) (Candidate, error) {
	meta, spec, ok := decode(raw)
	if !ok || s.UID == "" || s.Version == "" || s.Node == "" || s.Node == target || !label.MatchString(target) ||
		!candidate.MatchString(name) || name == s.Name || !label.MatchString(s.Namespace) ||
		meta["name"] != s.Name || meta["namespace"] != s.Namespace || meta["uid"] != s.UID ||
		meta["resourceVersion"] != s.Version || spec["nodeName"] != s.Node ||
		s.RestartPolicy != "" && spec["restartPolicy"] != s.RestartPolicy {
		return Candidate{}, ErrIdentity
	}
	containers, _ := spec["containers"].([]any)
	if !standalone(meta) || len(containers) != 1 || !absent(spec, "volumes", "initContainers", "ephemeralContainers",
		"schedulingGates", "resourceClaims", "overhead", "subdomain", "hostnameOverride") ||
		spec["hostNetwork"] == true || spec["hostIPC"] == true || spec["hostPID"] == true ||
		spec["shareProcessNamespace"] == true || spec["setHostnameAsFQDN"] == true ||
		spec["schedulerName"] != "default-scheduler" || spec["automountServiceAccountToken"] != false ||
		spec["enableServiceLinks"] != false {
		return Candidate{}, ErrProfile
	}
	container, _ := containers[0].(object)
	image, _ := container["image"].(string)
	if s.Container == "" || container["name"] != s.Container || ocistatus.ImageSource(image, s.Image) == "unverified" {
		return Candidate{}, ErrIdentity
	}
	if !absent(container, "volumeMounts", "volumeDevices", "livenessProbe", "startupProbe", "lifecycle", "restartPolicy", "restartPolicyRules") ||
		container["tty"] == true || container["stdin"] == true {
		return Candidate{}, ErrProfile
	}
	hostname := s.Name
	if spec["hostname"] != nil {
		hostname, _ = spec["hostname"].(string)
	}
	labels, _ := meta["labels"].(object)
	if labels == nil {
		labels = object{}
	}
	annotations, _ := meta["annotations"].(object)
	if !label.MatchString(hostname) || labels[Route] != nil || annotations["kubernetes.io/config.mirror"] != nil {
		return Candidate{}, ErrProfile
	}
	selectors, _ := spec["nodeSelector"].(object)
	if selectors == nil {
		selectors = object{}
	}
	ready := []any{object{"conditionType": Verified}}
	switch spec["runtimeClassName"] {
	case nil:
		if spec["readinessGates"] != nil || selectors[Hostname] != nil && selectors[Hostname] != target {
			return Candidate{}, ErrProfile
		}
	case "cmotion":
		if !reflect.DeepEqual(spec["readinessGates"], ready) || selectors[Hostname] != s.Node ||
			!candidate.MatchString(s.Name) || spec["hostname"] == nil {
			return Candidate{}, ErrProfile
		}
	default:
		return Candidate{}, ErrProfile
	}
	delete(spec, "nodeName")
	container["image"] = s.Image
	spec["hostname"] = hostname
	selectors[Hostname] = target
	spec["nodeSelector"] = selectors
	spec["runtimeClassName"] = "cmotion"
	spec["schedulingGates"] = []any{object{"name": Gate}}
	spec["readinessGates"] = ready
	labels[Route] = name
	clean := object{"name": name, "namespace": s.Namespace, "labels": labels}
	if len(annotations) > 0 {
		clean["annotations"] = annotations
	}
	return Candidate{object{"apiVersion": "v1", "kind": "Pod", "metadata": clean, "spec": spec}, s.UID}, nil
}

// Request includes the full private workload. Send only to the original
// API server for the preview or the separately gated lab reservation.
// Never log or store the returned bytes.
func (c Candidate) Request() (json.RawMessage, error) {
	if c.request == nil {
		return nil, ErrProfile
	}
	return json.Marshal(c.request)
}

// Compare ignores server-managed metadata and status. Assigned ownership,
// new finalizers, changed gates or any admission mutation fail comparison.
func (c Candidate) Compare(raw json.RawMessage) Comparison {
	meta, spec, ok := decode(raw)
	if !ok || c.request == nil {
		return Comparison{}
	}
	want := c.request["metadata"].(object)
	uid, _ := meta["uid"].(string)
	return Comparison{
		Identity:    standalone(meta) && uid != "" && uid != c.sourceUID && meta["name"] == want["name"] && meta["namespace"] == want["namespace"],
		Labels:      reflect.DeepEqual(meta["labels"], want["labels"]),
		Annotations: reflect.DeepEqual(meta["annotations"], want["annotations"]),
		Spec:        reflect.DeepEqual(spec, c.request["spec"]),
	}
}
