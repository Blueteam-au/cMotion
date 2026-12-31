package plan

import (
	"encoding/json"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
)

// The default-policy path leaves the Service selector intact. Its source
// disappears before the replacement can start or become Ready.
const (
	BeforeEviction  = "before-eviction"
	AfterRetirement = "after-retirement"
	BeforeReadiness = "before-readiness"
	AfterReadiness  = "after-readiness"
)

type routeMembership struct {
	policy                                   string
	source, originalEndpoint, waiting, ready bool
}

func membershipAt(stage string) routeMembership {
	switch stage {
	case Select:
		return routeMembership{policy: "Never", source: true, originalEndpoint: true}
	case Held:
		return routeMembership{policy: "Never", source: true}
	case Serving:
		return routeMembership{policy: "Never", source: true, ready: true}
	case Retired:
		return routeMembership{policy: "Never", ready: true}
	case BeforeEviction:
		return routeMembership{policy: "Always", source: true, originalEndpoint: true, waiting: true}
	case AfterRetirement:
		return routeMembership{policy: "Always", waiting: true}
	case BeforeReadiness:
		return routeMembership{policy: "Always"}
	case AfterReadiness:
		return routeMembership{policy: "Always", ready: true}
	}
	return routeMembership{}
}

// waitingTarget checks a pending API Pod against a separate CRI observation.
// A kubelet still blocked on create can have no IP in Pod status. Always
// check the actual sandbox IP in other Pods and EndpointSlices.
func (h Handoff) waitingTarget(p *pod) bool {
	a, b := h.Source.Identity, h.Destination.Identity
	m, s, status := p.Metadata, p.Spec, p.Status
	if m.Name != b.Name || m.ResourceVersion == "" || m.DeletionTimestamp != "" ||
		len(m.OwnerReferences)+len(m.Finalizers) != 0 || s.NodeName != h.Destination.Node ||
		s.RuntimeClassName != "cmotion" || s.HostIPC || s.HostNetwork || s.HostPID || s.ShareProcessNamespace ||
		s.RestartPolicy != "Always" || len(s.InitContainers)+len(s.EphemeralContainers)+len(s.Volumes)+len(s.SchedulingGates) != 0 ||
		len(s.ReadinessGates) != 1 || s.ReadinessGates[0].ConditionType != replacement.Verified ||
		len(s.Containers) != 1 || s.Containers[0].Name != a.Container || s.Containers[0].Image != a.Image ||
		status.Phase != "Pending" || status.QoSClass != h.Source.QoS || len(status.InitContainerStatuses) != 0 || len(status.ContainerStatuses) > 1 {
		return false
	}
	for _, c := range status.ContainerStatuses {
		if c.Name != a.Container || c.State.Running != nil || c.State.Terminated != nil || c.State.Waiting == nil ||
			c.Ready || c.RestartCount != 0 ||
			c.ContainerID != "" && c.ContainerID != "containerd://"+b.ID || c.ImageID != "" && c.ImageID != a.Image {
			return false
		}
	}
	seen := map[string]bool{}
	for _, c := range status.Conditions {
		if seen[c.Type] || c.Type == replacement.Verified ||
			(c.Type == "Ready" || c.Type == "ContainersReady") && c.Status != "False" {
			return false
		}
		seen[c.Type] = true
	}
	return status.PodIP == "" && len(status.PodIPs) == 0 ||
		status.PodIP == b.IP && len(status.PodIPs) == 1 && status.PodIPs[0].IP == b.IP
}

// InspectReservation binds the API's sole selectable route to a known CNI
// address. Waiting stages accept no running destination identity. Later
// stages require a real, matching CRI task in the previously observed sandbox.
func (h Handoff) InspectReservation(stage string, w cristatus.WaitingSandbox, raw json.RawMessage) (RouteObservation, error) {
	var v routeView
	var zero RouteObservation
	step := membershipAt(stage)
	a, p := h.Source.Identity, w.Scope
	if step.policy != "Always" || !w.Valid() || !h.validSource() || w.Namespace != a.Namespace ||
		!replacement.CandidateName(w.Name) || a.Name == w.Name || w.IP == a.IP || a.UID == p.UID || a.ID == p.ID ||
		a.Sandbox == p.Sandbox || a.RuntimeVersion != p.RuntimeVersion ||
		json.Unmarshal(raw, &v) != nil || !v.Pods.full("v1", "PodList") || !v.Services.full("v1", "ServiceList") ||
		!v.Slices.full("discovery.k8s.io/v1", "EndpointSliceList") {
		return zero, errRouteChange
	}
	if step.waiting {
		if h.Destination.Identity != (cristatus.Identity{}) {
			return zero, errRouteChange
		}
		// Only routing fields. Never synthesize a PID or start time.
		h.Destination.Identity = cristatus.Identity{UID: p.UID, ID: p.ID, Name: w.Name, IP: w.IP}
	} else if b := h.Destination.Identity; !h.valid() || b.Name != w.Name || b.UID != p.UID || b.ID != p.ID ||
		b.Sandbox != p.Sandbox || b.IP != w.IP || b.RuntimeVersion != p.RuntimeVersion {
		return zero, errRouteChange
	}
	// Every observation requires the original selector and resource version.
	svc, base, ok := h.readService(&v, Select)
	if !ok {
		return zero, errRouteChange
	}
	src, dst, ok := h.readPods(&v, base, stage)
	if !ok || !h.checkEndpoints(&v, svc, src, dst, stage) {
		return zero, errRouteChange
	}
	result := RouteObservation{Stage: stage, Service: ref("Service", svc.Metadata), Configuration: digestRoutes(svc.Spec),
		DestinationUID: p.UID, SelectorTerms: len(base)}
	if step.originalEndpoint {
		result.ReadyUID = a.UID
	}
	if step.ready {
		result.ReadyUID = p.UID
	}
	return result, nil
}
