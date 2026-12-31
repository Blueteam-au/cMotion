// Package plan inspects native Kubernetes workloads. It has no execution path.
// Default inventories only get or list. Explicit dry runs can also ask
// admission to evaluate a Pod or eviction. Never return raw API responses.
package plan

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/cristatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/csistatus"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/mountstate"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/replacement"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

type reader interface {
	Resource(context.Context, any, any, ...string) error
}

// Options has no journal, approval or force switch. A namespace-scoped
// inventory must never be confused with a whole-node evacuation.
type Options struct {
	RetainLocalClaim                                                                    bool
	NodeRuntime                                                                         *cristatus.Inventory
	Workers                                                                             []workerstatus.Receipt
	CSI                                                                                 []csistatus.Receipt
	Reservation, StandbyClaim                                                           string
	AuditEvictions                                                                      bool
	AuditAdmission                                                                      bool
	AuditOCI                                                                            bool
	Mounts                                                                              []mountstate.Receipt
	EBS                                                                                 *EBSEvidence
	CRI                                                                                 []cristatus.Receipt
	Resource, Namespace, To                                                             string
	AllNamespaces, Snapshots, AuditSnapshots, AuditVolumes, AuditRoutes, AuditPlacement bool
}

var label = regexp.MustCompile("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

func validName(s string) bool {
	if len(s) > 253 {
		return false
	}
	for _, part := range strings.Split(s, ".") {
		if !label.MatchString(part) {
			return false
		}
	}
	return true
}

func (o Options) Validate() error {
	kind, name, _ := strings.Cut(o.Resource, "/")
	if !slices.Contains([]string{"pod", "deployment", "statefulset", "node"}, kind) || !validName(name) || !validName(o.To) {
		return fmt.Errorf("specify pod/NAME, deployment/NAME, statefulset/NAME or node/NAME and --to NODE")
	}
	if o.NodeRuntime != nil && (kind != "node" || !o.AllNamespaces || o.NodeRuntime.Node != name) {
		return fmt.Errorf("source runtime inventory needs the same node/NAME and --all-namespaces")
	}
	if o.Reservation != "" && (o.AuditAdmission || !replacement.CandidateName(o.Reservation) || kind != "pod" || o.Reservation == name) {
		return fmt.Errorf("--compare-reservation requires pod/NAME, a separate copy name and no --audit-admission")
	}
	if o.AuditAdmission && kind != "pod" {
		return fmt.Errorf("--audit-admission applies only to one standalone pod/NAME")
	}
	if o.RetainLocalClaim && (o.StandbyClaim != "" || !o.AuditVolumes || !o.AuditAdmission && o.Reservation == "") {
		return fmt.Errorf("--retain-local-claim requires a Pod admission or reservation check with volume auditing and no standby claim")
	}
	if o.StandbyClaim != "" && (!validName(o.StandbyClaim) || !o.AuditVolumes || !o.AuditAdmission && o.Reservation == "") {
		return fmt.Errorf("--standby-claim requires a Pod admission or reservation check with volume auditing")
	}
	if o.AllNamespaces {
		if kind != "node" || o.Namespace != "" {
			return fmt.Errorf("--all-namespaces applies only to node plans without -n")
		}
	} else if len(o.Namespace) > 63 || !label.MatchString(o.Namespace) {
		return fmt.Errorf("specify a namespace with -n or use --all-namespaces for a node")
	}
	if kind == "node" && name == o.To {
		return fmt.Errorf("source and destination node are identical")
	}
	return nil
}

// These are projections, not types for writing resources back to the API.
// Deliberately omit commands, environment and credentials. CSI volume
// handles are compared in memory only and are never included in reports.
type meta struct {
	Name, Namespace, UID, ResourceVersion, DeletionTimestamp, CreationTimestamp string
	Generation                                                                  int64
	Labels, Annotations                                                         map[string]string
	OwnerReferences                                                             []owner
	Finalizers                                                                  []string
}
type owner struct {
	APIVersion, Kind, Name, UID string
	Controller                  bool
}
type condition struct{ Type, Status string }
type requirement struct {
	Key, Operator string
	Values        []string
}
type selector struct {
	MatchLabels      map[string]string
	MatchExpressions []requirement
}
type terms struct {
	NodeSelectorTerms []struct{ MatchExpressions, MatchFields []requirement }
}
type volume struct {
	HostPath  *hostSource
	NFS       *nfsSource
	Name      string
	ConfigMap *struct {
		Optional bool
		Items    []struct{}
	}
	Secret, DownwardAPI, EmptyDir *struct{}
	Projected                     *struct {
		Sources []struct{ ServiceAccountToken *struct{} }
	}
	PersistentVolumeClaim *struct {
		ClaimName string
		ReadOnly  bool
	}
}
type container struct {
	Name, Image, RestartPolicy string
	TTY, Stdin                 bool
	SecurityContext            struct {
		Privileged, ReadOnlyRootFilesystem bool
		RunAsUser, RunAsGroup              *int64
		AllowPrivilegeEscalation           *bool
		Capabilities                       struct{ Add, Drop []string }
	}
	Resources    struct{ Requests, Limits map[string]string }
	VolumeMounts []struct {
		Name, MountPath, SubPath, SubPathExpr, MountPropagation string
		ReadOnly                                                bool
	}
	VolumeDevices                                          []any
	LivenessProbe, Lifecycle, StartupProbe, ReadinessProbe any
	Ports                                                  []struct {
		Name, Protocol          string
		HostPort, ContainerPort int
	}
}
type containerStatus struct {
	Name, ContainerID, ImageID string
	Ready                      bool
	RestartCount               int
	State                      struct {
		Running             *struct{ StartedAt string }
		Waiting, Terminated *struct{}
	}
}
type pod struct {
	Metadata meta
	Spec     struct {
		SecurityContext                                          struct{ RunAsUser, RunAsGroup *int64 }
		Hostname                                                 string
		SetHostnameAsFQDN                                        bool
		Overhead                                                 map[string]string
		Resources                                                struct{ Requests map[string]string }
		NodeName, RestartPolicy, RuntimeClassName, SchedulerName string
		NodeSelector                                             map[string]string
		HostNetwork, HostPID, HostIPC, ShareProcessNamespace     bool
		Containers, InitContainers                               []container
		EphemeralContainers, SchedulingGates                     []any
		TopologySpreadConstraints                                []spreadConstraint
		ReadinessGates                                           []struct{ ConditionType string }
		Volumes                                                  []volume
		Tolerations                                              []struct {
			Key, Value, Operator, Effect string
			TolerationSeconds            *int64
		}
		Affinity struct {
			NodeAffinity                 struct{ RequiredDuringSchedulingIgnoredDuringExecution *terms }
			PodAffinity, PodAntiAffinity *podAffinity
		}
	}
	Status struct {
		Phase, PodIP, QoSClass                   string
		PodIPs                                   []struct{ IP string }
		Conditions                               []condition
		ContainerStatuses, InitContainerStatuses []containerStatus
	}
}
type workload struct {
	Metadata meta
	Spec     struct {
		Selector             *selector
		Paused               bool
		Replicas             int
		Ordinals             struct{ Start int }
		ServiceName          string
		VolumeClaimTemplates []struct{ Metadata meta }
	}
	Status struct {
		ObservedGeneration                                          int64
		Replicas, UpdatedReplicas, ReadyReplicas, AvailableReplicas int
		CurrentRevision, UpdateRevision                             string
	}
}
type pdb struct {
	Metadata meta
	Spec     struct{ Selector *selector }
	Status   struct {
		ObservedGeneration int64
		DisruptionsAllowed int
	}
}
type service struct {
	Metadata meta
	Spec     struct {
		ClusterIP, Type, SessionAffinity, InternalTrafficPolicy, TrafficDistribution string
		ClusterIPs, IPFamilies, ExternalIPs                                          []string
		Ports                                                                        []servicePort
		Selector                                                                     map[string]string
		PublishNotReadyAddresses                                                     bool
	}
}
type node struct {
	Metadata meta
	Spec     struct {
		PodCIDR       string
		PodCIDRs      []string
		ProviderID    string
		Unschedulable bool
		Taints        []struct{ Key, Value, Effect string }
	}
	Status struct {
		Addresses       []struct{ Type, Address string }
		VolumesAttached []struct{ Name string }
		VolumesInUse    []string
		NodeInfo        struct{ Architecture, OperatingSystem, KernelVersion, ContainerRuntimeVersion, KubeletVersion, BootID string }
		Allocatable     map[string]string
		Conditions      []condition
	}
}
type inventory struct {
	mounts   *mountIndex
	topology *topologyInventory
	routes   *routeIndex
	evidence runtimeEvidence
	Options
	pods                                 []pod
	deployments, replicas, sets, daemons []workload
	pdbs                                 []pdb
	services                             []service
	nodes                                map[string]node
	storage
}

func get(ctx context.Context, k reader, kind, name string, dest any) error {
	if !validName(name) {
		return fmt.Errorf("invalid %s name", kind)
	}
	if err := k.Resource(ctx, nil, dest, "get", kind, name); err != nil {
		return fmt.Errorf("inspect %s/%s: %w", kind, name, err)
	}
	return nil
}

func list[T any](ctx context.Context, k reader, all bool, resource string, dest *[]T) error {
	var l struct {
		Metadata struct {
			Continue           string
			RemainingItemCount int64
		}
		Items []T
	}
	args := []string{"get", resource}
	if all {
		args = append(args, "--all-namespaces")
	}
	if err := k.Resource(ctx, nil, &l, args...); err != nil {
		return fmt.Errorf("inventory %s: %w", resource, err)
	}
	if l.Items == nil || l.Metadata.Continue != "" || l.Metadata.RemainingItemCount != 0 {
		return fmt.Errorf("inventory %s: missing or incomplete list", resource)
	}
	*dest = l.Items
	return nil
}

// Inspect reads only the resource kinds needed by the selected scope. Missing
// permission or discovery failures must never look like an empty inventory.
func Inspect(ctx context.Context, k reader, o Options) (Report, error) {
	if err := o.Validate(); err != nil {
		return Report{}, err
	}
	if o.AuditSnapshots {
		o.Snapshots = true
	}
	if o.CSI != nil || o.EBS != nil || o.Mounts != nil || o.AuditSnapshots {
		o.AuditVolumes = true
	}
	i := inventory{Options: o, nodes: map[string]node{}}
	kind, name, _ := strings.Cut(o.Resource, "/")
	if o.AuditPlacement {
		if err := i.readTopology(ctx, k); err != nil {
			return Report{}, err
		}
	} else if err := list(ctx, k, o.AllNamespaces, "pods", &i.pods); err != nil {
		return Report{}, err
	}
	needRS, needSets, needDaemons := kind == "deployment", kind == "statefulset", false
	for _, p := range i.pods {
		if !i.inScope(p) {
			continue
		}
		for _, r := range p.Metadata.OwnerReferences {
			needRS = needRS || r.Controller && r.Kind == "ReplicaSet"
			needDaemons = needDaemons || r.Controller && r.Kind == "DaemonSet"
			needSets = needSets || r.Controller && r.Kind == "StatefulSet"
		}
	}
	if needRS {
		if err := list(ctx, k, o.AllNamespaces, "replicasets.apps", &i.replicas); err != nil {
			return Report{}, err
		}
		if err := list(ctx, k, o.AllNamespaces, "deployments.apps", &i.deployments); err != nil {
			return Report{}, err
		}
	}
	if needDaemons {
		if err := list(ctx, k, o.AllNamespaces, "daemonsets.apps", &i.daemons); err != nil {
			return Report{}, err
		}
	}
	if needSets {
		if err := list(ctx, k, o.AllNamespaces, "statefulsets.apps", &i.sets); err != nil {
			return Report{}, err
		}
	}
	if err := list(ctx, k, o.AllNamespaces, "poddisruptionbudgets.policy", &i.pdbs); err != nil {
		return Report{}, err
	}
	if err := list(ctx, k, o.AllNamespaces, "services", &i.services); err != nil {
		return Report{}, err
	}
	if o.AuditRoutes {
		var slices []endpointSlice
		if err := list(ctx, k, o.AllNamespaces, "endpointslices.discovery.k8s.io", &slices); err != nil {
			return Report{}, err
		}
		i.routes = indexRoutes(i.pods, i.services, slices)
	}
	names := []string{o.To}
	if kind == "node" {
		names = append(names, name)
	}
	selected := []pod{}
	for _, p := range i.pods {
		if !i.inScope(p) {
			continue
		}
		selected = append(selected, p)
		if n := p.Spec.NodeName; n != "" && !slices.Contains(names, n) {
			names = append(names, n)
		}
	}
	if i.topology != nil {
		for _, p := range selected {
			if migrating(p) {
				i.topology.moving[p.Metadata.UID] = true
			}
		}
	}
	for _, n := range names {
		if i.topology != nil {
			if _, ok := i.nodes[n]; !ok {
				return Report{}, fmt.Errorf("missing node identity for %s", n)
			}
			continue
		}
		var v node
		if err := get(ctx, k, "nodes", n, &v); err != nil {
			return Report{}, err
		}
		if v.Metadata.Name != n || v.Metadata.UID == "" {
			return Report{}, fmt.Errorf("missing node identity for %s", n)
		}
		i.nodes[n] = v
	}
	if err := i.prepareEvidence(ctx, k, selected); err != nil {
		return Report{}, err
	}
	if err := i.readStorage(ctx, k, selected); err != nil {
		return Report{}, err
	}
	if err := i.prepareMounts(names); err != nil {
		return Report{}, err
	}
	r, err := i.report(selected, kind, name)
	if err != nil {
		return Report{}, err
	}
	if err = i.compareWorkers(names, &r); err != nil {
		return Report{}, err
	}
	if o.AuditAdmission || o.Reservation != "" {
		if err = i.preview(ctx, k, selected, &r); err != nil {
			return Report{}, err
		}
	}
	if o.AuditEvictions {
		if err = i.evictions(ctx, k, selected, &r); err != nil {
			return Report{}, err
		}
	}
	return r, nil
}

func (i inventory) inScope(p pod) bool {
	kind, name, _ := strings.Cut(i.Resource, "/")
	m := p.Metadata
	if !i.AllNamespaces && m.Namespace != i.Namespace {
		return false
	}
	switch kind {
	case "pod":
		return m.Name == name
	case "node":
		return p.Spec.NodeName == name
	case "statefulset":
		return controlledBy(m, "StatefulSet", name)
	case "deployment":
		for _, r := range i.replicas {
			if r.Metadata.Namespace == m.Namespace && controlledBy(r.Metadata, "Deployment", name) && controlledBy(m, "ReplicaSet", r.Metadata.Name) {
				return true
			}
		}
	}
	return false
}
func controlledBy(m meta, kind, name string) bool {
	for _, o := range m.OwnerReferences {
		if o.Controller && o.Kind == kind && o.Name == name {
			return true
		}
	}
	return false
}
