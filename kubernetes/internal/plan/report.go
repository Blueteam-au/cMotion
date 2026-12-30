package plan

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/ocistatus"
)

// Identity pins the object observed. Resource versions across different
// kinds are not a transaction. Re-read every fence at any future cutover.
type Identity struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
	Version   string `json:"resourceVersion"`
}

func ref(kind string, m meta) Identity {
	return Identity{kind, m.Namespace, m.Name, m.UID, m.ResourceVersion}
}

type Report struct {
	EvictionsAudited bool              `json:"evictionsAudited,omitempty"`
	WorkerChecks     []WorkerCheck     `json:"workerChecks,omitempty"`
	CSIAudited       bool              `json:"csiAudited,omitempty"`
	OCIAudited       bool              `json:"ociAudited,omitempty"`
	SnapshotsAudited bool              `json:"snapshotsAudited,omitempty"`
	MountWorkers     map[string]string `json:"mountWorkers,omitempty"`
	MountsAudited    bool              `json:"mountsAudited,omitempty"`
	PlacementAudited bool              `json:"placementAudited,omitempty"`
	RoutesAudited    bool              `json:"routesAudited,omitempty"`
	Evacuation       *Evacuation       `json:"evacuation,omitempty"`
	DriverCapacity   []DriverCapacity  `json:"driverCapacity,omitempty"`
	Capacity         []Capacity        `json:"capacity,omitempty"`
	Scope            string            `json:"scope"`
	Subject          Identity          `json:"subject"`
	Destination      Identity          `json:"destination"`
	Allocatable      map[string]string `json:"destinationAllocatable"`
	Executable       bool              `json:"executable"`
	Requirements     []string          `json:"requirements"`
	Blockers         []string          `json:"blockers,omitempty"`
	Pods             []PodPlan         `json:"pods"`
}

// InventoryClear describes one cordoned, all-namespace observation. It is
// never permission to terminate a worker. DaemonSets can still be serving.
type Evacuation struct {
	Runtime        *NodeRuntime `json:"runtime,omitempty"`
	Mounts         *NodeMounts  `json:"mounts,omitempty"`
	Routes         *NodeRoutes  `json:"routes,omitempty"`
	Storage        *NodeStorage `json:"storage,omitempty"`
	WholeNode      bool         `json:"wholeNode"`
	Cordoned       bool         `json:"cordoned"`
	Remaining      []Identity   `json:"remaining"`
	Retained       []Identity   `json:"retainedDaemonSets"`
	Terminal       []Identity   `json:"terminal"`
	InventoryClear bool         `json:"inventoryClear"`
}

func (i inventory) evacuation(name string, rows []PodPlan) *Evacuation {
	n := i.nodes[name]
	e := &Evacuation{WholeNode: i.AllNamespaces, Cordoned: n.Spec.Unschedulable, Remaining: []Identity{}, Retained: []Identity{}, Terminal: []Identity{}}
	for _, p := range rows {
		switch {
		case p.Strategy == "terminal" && len(p.Blockers) == 0:
			e.Terminal = append(e.Terminal, p.Identity)
		case p.Strategy == "retain-daemonset" && len(p.Blockers) == 0:
			e.Retained = append(e.Retained, p.Identity)
		default:
			e.Remaining = append(e.Remaining, p.Identity)
		}
	}
	e.InventoryClear = e.WholeNode && e.Cordoned && ready(n.Status.Conditions) && n.Metadata.DeletionTimestamp == "" && len(e.Remaining) == 0
	if i.routes != nil && i.AllNamespaces {
		e.Routes = i.auditNodeRoutes(name, e.Retained)
		e.InventoryClear = e.InventoryClear && e.Routes.NoSourceReferences
	}
	if i.mounts != nil && i.AllNamespaces {
		e.Mounts = i.nodeMounts(name)
		e.InventoryClear = e.InventoryClear && e.Mounts.NoReportedMounts
	}
	if i.nodeAudit() {
		e.Storage = i.audit(name, rows)
		e.InventoryClear = e.InventoryClear && e.Storage.NoReportedVolumes
	}
	return e
}

type Budget struct {
	Identity
	DisruptionsAllowed int  `json:"disruptionsAllowed"`
	Current            bool `json:"current"`
}

// ContainerPlan preserves spec order and excludes private evidence keys.
type ContainerPlan struct {
	OCI       *OCIPlan          `json:"oci,omitempty"`
	CRI       string            `json:"cri,omitempty"`
	Readiness string            `json:"readinessProbe,omitempty"`
	Name      string            `json:"name"`
	Role      string            `json:"role"`
	Ready     bool              `json:"ready"`
	Restarts  int               `json:"restarts"`
	Pinned    bool              `json:"digestPinned"`
	Requests  map[string]string `json:"requests,omitempty"`
	Limits    map[string]string `json:"limits,omitempty"`
}

type PodPlan struct {
	RestartPolicy string          `json:"restartPolicy,omitempty"`
	Eviction      string          `json:"eviction,omitempty"`
	Admission     *AdmissionAudit `json:"admission,omitempty"`
	Placement     *PlacementAudit `json:"placement,omitempty"`
	Routes        *RoutePlan      `json:"routes,omitempty"`
	QoSClass      string          `json:"qosClass,omitempty"`
	NodeFit       NodeFit         `json:"nodeFit,omitempty"`
	Containers    []ContainerPlan `json:"containers,omitempty"`
	FromUID       string          `json:"fromUID,omitempty"`
	Revision      string          `json:"revision,omitempty"`
	Identity
	From       string            `json:"from"`
	Strategy   string            `json:"strategy"`
	Owners     []Identity        `json:"owners,omitempty"`
	Ordinal    *int              `json:"ordinal,omitempty"`
	Services   []Identity        `json:"services,omitempty"`
	Budgets    []Budget          `json:"budgets,omitempty"`
	Volumes    []VolumePlan      `json:"volumes,omitempty"`
	FileInputs []FileInput       `json:"fileInputs,omitempty"`
	Requests   map[string]string `json:"requests,omitempty"`
	Limits     map[string]string `json:"limits,omitempty"`
	Blockers   []string          `json:"blockers,omitempty"`
}

func (r *PodPlan) block(s string) {
	if !slices.Contains(r.Blockers, s) {
		r.Blockers = append(r.Blockers, s)
	}
}

func (i inventory) report(selected []pod, kind, name string) (Report, error) {
	dst := i.nodes[i.To]
	r := Report{MountsAudited: i.mounts != nil, PlacementAudited: i.topology != nil, RoutesAudited: i.AuditRoutes, Scope: i.Namespace, Destination: ref("Node", dst.Metadata), Allocatable: dst.Status.Allocatable, Pods: []PodPlan{},
		Requirements: []string{
			"inspection only, with no runtime or storage handoff authorized",
			"revalidate identities, scheduler capacity, placement, admission and disruption budgets before each move",
			"prove source fencing, execution continuity, replacement readiness and traffic handoff",
		},
	}
	if i.AllNamespaces {
		r.Scope = "all namespaces"
	}
	switch kind {
	case "node":
		r.Subject = ref("Node", i.nodes[name].Metadata)
		if !i.AllNamespaces {
			r.Requirements = append(r.Requirements, "other namespaces on this node were excluded")
		}
		r.Requirements = append(r.Requirements, "cordon and re-inventory the entire node before and after serial moves")
	case "pod":
		if len(selected) == 1 {
			r.Subject = ref("Pod", selected[0].Metadata)
		}
	default:
		ws, k := i.deployments, "Deployment"
		if kind == "statefulset" {
			ws, k = i.sets, "StatefulSet"
		}
		w := lookup(ws, i.Namespace, name)
		r.Subject = ref(k, w.Metadata)
		if w.Spec.Replicas != len(selected) || !stable(w) {
			r.Blockers = append(r.Blockers, "controller replica count or revision is unsettled")
		}
	}
	if r.Subject.UID == "" {
		return Report{}, fmt.Errorf("missing identity for %s", i.Resource)
	}
	if len(selected) == 0 && kind != "node" {
		r.Blockers = append(r.Blockers, "no Pods in scope")
	}
	for _, p := range selected {
		v := i.assess(p)
		i.compareEvidence(p, &v)
		v.checkImagePins()
		i.compareMounts(&v)
		if i.routes != nil {
			i.routes.compare(p, &v)
		}
		r.Pods = append(r.Pods, v)
		if len(v.Blockers) > 0 {
			r.Blockers = append(r.Blockers, fmt.Sprintf("%s/%s has blockers", v.Namespace, v.Name))
		}
	}
	if i.backups != nil {
		r.SnapshotsAudited = true
		r.Requirements = append(r.Requirements, "snapshot and copy metadata cannot establish historical PVC identity, application consistency, provider ownership or a final storage delta")
	}
	if i.mounts != nil {
		r.MountWorkers = map[string]string{}
		for _, item := range i.Mounts {
			r.MountWorkers[item.Node] = item.WorkerKey()
		}
		r.Requirements = append(r.Requirements, "recheck kubelet publish and staging paths and prove storage ownership independently before handoff")
	}
	if i.topology != nil {
		r.Requirements = append(r.Requirements, "cross-namespace placement assumes unchanged labels and serial moves. Recheck the admitted spec and require a real scheduler binding")
	}
	if i.AuditRoutes {
		r.Requirements = append(r.Requirements, "probe each live traffic path and rule out direct clients, stale connections and consumers outside the selected EndpointSlice scope")
	}
	if i.CSI != nil {
		if err := i.compareCSI(&r); err != nil {
			return Report{}, err
		}
	}
	if i.EBS != nil {
		if err := i.checkEBSScope(&r); err != nil {
			return Report{}, err
		}
	}
	if i.AuditOCI {
		// Storage and RuntimeClass reads can take long enough for the first
		// observation to expire. Check the full set again before reporting.
		now := time.Now()
		for _, r := range i.CRI {
			if !r.OCI.Fresh(now) {
				return Report{}, fmt.Errorf("OCI observations expired during inventory")
			}
		}
		r.OCIAudited = true
		r.Requirements = append(r.Requirements, "pin replacements to the same running digest without resolving tags again. Compare the full destination bundle and live kernel state independently")
	}
	if i.CRI != nil {
		if len(i.evidence.tasks) != 0 {
			return Report{}, fmt.Errorf("CRI evidence outside the selected workload or running container set")
		}
		r.Requirements = append(r.Requirements, "compare fresh trusted worker observations again before cutover, supplied CRI data cannot prove ownership")
	}
	i.capacity(&r, selected)
	i.driverCapacity(&r)
	slices.SortFunc(r.Pods, func(a, b PodPlan) int { return strings.Compare(a.Namespace+"/"+a.Name, b.Namespace+"/"+b.Name) })
	if kind == "node" {
		r.Evacuation = i.evacuation(name, r.Pods)
		if i.NodeRuntime != nil {
			if err := i.auditNodeRuntime(name, selected, r.Evacuation); err != nil {
				return Report{}, err
			}
			e := r.Evacuation
			if !e.Runtime.Accounted(len(e.Remaining), len(e.Retained), time.Now()) {
				r.Blockers = append(r.Blockers, "source runtime and Kubernetes Pod inventory disagree or contain unsettled tasks")
			} else if len(e.Remaining) == 0 && !e.Runtime.NoResidual {
				r.Blockers = append(r.Blockers, "source runtime still lists inactive sandboxes or exited containers")
			}
		}
		if mounts := r.Evacuation.Mounts; mounts != nil && mounts.Unmatched > 0 {
			r.Blockers = append(r.Blockers, "unmatched source kubelet mounts require inspection")
		}
		if routes := r.Evacuation.Routes; routes != nil {
			if routes.Unmatched > 0 || routes.InvalidNetwork {
				r.Blockers = append(r.Blockers, "unmatched source endpoints or invalid Node network data")
			}
			if routes.RetainedObservations > 0 {
				r.Blockers = append(r.Blockers, "retained DaemonSets have observed endpoints on the source")
			}
		}
		if a := r.Evacuation.Storage; a == nil {
			r.Requirements = append(r.Requirements, "use --all-namespaces --audit-volumes to check source attachments during evacuation")
		} else {
			r.Requirements = append(r.Requirements, "verify unmount and storage provider release independently of Kubernetes observations")
			if a.Unmatched > 0 {
				r.Blockers = append(r.Blockers, "unmatched source attachment or Node volume status")
			}
		}
	}
	slices.Sort(r.Blockers)
	return r, nil
}

// Never copy commands, URLs, headers, ports or other probe inputs to a plan.
func readinessMethod(v any) string {
	if v == nil {
		return ""
	}
	probe, _ := v.(map[string]any)
	action := "unknown"
	for _, name := range []string{"tcpSocket", "httpGet", "exec", "grpc"} {
		if raw, exists := probe[name]; exists {
			if _, ok := raw.(map[string]any); !ok || action != "unknown" {
				return "unknown"
			}
			action = name
		}
	}
	return action
}

func (r *PodPlan) containers(p pod) {
	s := p.Spec
	if len(s.EphemeralContainers) != 0 {
		r.block("ephemeral containers require an independent lifecycle")
	}
	if len(s.Containers) == 0 || len(s.Containers) != len(p.Status.ContainerStatuses) || len(s.InitContainers) != len(p.Status.InitContainerStatuses) {
		r.block("missing or unexpected container status")
	}
	if len(s.Containers)+len(s.InitContainers) > 1 {
		r.block("all running containers require coordinated freeze, restore, readiness and handoff")
	} else if len(s.Containers) == 1 {
		r.Requests, r.Limits = s.Containers[0].Resources.Requests, s.Containers[0].Resources.Limits
	}
	seen := map[string]bool{}
	ids := map[string]bool{}
	check := func(c container, role string, states []containerStatus) {
		var st containerStatus
		for _, candidate := range states {
			if c.Name == candidate.Name {
				if st.Name != "" {
					r.block("ambiguous container status")
				}
				st = candidate
			}
		}
		if c.Name == "" || seen[c.Name] || st.ContainerID != "" && ids[st.ContainerID] {
			r.block("ambiguous container identity")
		}
		seen[c.Name], ids[st.ContainerID] = true, true
		readiness := readinessMethod(c.ReadinessProbe)
		r.Containers = append(r.Containers, ContainerPlan{
			Name: c.Name, Role: role, Ready: st.Ready, Restarts: st.RestartCount,
			Pinned: ocistatus.Pinned(c.Image), Requests: c.Resources.Requests, Limits: c.Resources.Limits,
			Readiness: readiness,
		})
		if role == "init" {
			r.block("ordinary init containers may repeat initialization")
			return
		}
		security := c.SecurityContext
		user, group := account(p, c)
		if user == nil || *user <= 0 || group == nil || *group <= 0 || !security.ReadOnlyRootFilesystem || security.AllowPrivilegeEscalation == nil ||
			*security.AllowPrivilegeEscalation || len(security.Capabilities.Add) > 0 || !slices.Contains(security.Capabilities.Drop, "ALL") {
			r.block("runtime lab requires a non-root UID and GID, read-only image, no capabilities and no privilege escalation")
		}
		if !st.Ready || st.Name != c.Name || st.State.Running == nil || st.RestartCount != 0 || !strings.HasPrefix(st.ContainerID, "containerd://") || st.ImageID == "" {
			r.block("container identity, restart history or readiness is incompatible")
		}
		if c.Stdin || c.TTY || c.SecurityContext.Privileged || c.LivenessProbe != nil || c.StartupProbe != nil || c.Lifecycle != nil {
			r.block("terminal, privileged container or lifecycle can interfere with fencing")
		}
		if c.ReadinessProbe != nil {
			if readiness == "tcpSocket" {
				r.block("preserve TCP readiness and verify kubelet probe success before publication")
			} else {
				r.block("readiness action needs an independent lifecycle and traffic check")
			}
		}
		for _, port := range c.Ports {
			if port.HostPort != 0 {
				r.block("host port requires an external traffic handoff")
			}
		}
		if len(c.VolumeDevices) > 0 {
			r.block("raw block devices are unsupported")
		}
		for _, mount := range c.VolumeMounts {
			if mount.SubPath != "" || mount.SubPathExpr != "" {
				r.block("subPath mount needs explicit remapping")
			}
		}
	}
	for _, c := range s.InitContainers {
		role := "init"
		if c.RestartPolicy == "Always" {
			role = "sidecar"
		}
		check(c, role, p.Status.InitContainerStatuses)
	}
	for _, c := range s.Containers {
		check(c, "app", p.Status.ContainerStatuses)
	}
}

func (i inventory) assess(p pod) PodPlan {
	m, s := p.Metadata, p.Spec
	r := PodPlan{Identity: ref("Pod", m), RestartPolicy: s.RestartPolicy, From: s.NodeName, FromUID: i.nodes[s.NodeName].Metadata.UID, Strategy: "replace-standalone"}
	switch p.Status.QoSClass {
	case "BestEffort", "Burstable", "Guaranteed":
		r.QoSClass = p.Status.QoSClass
	case "":
	default:
		r.block("unknown Pod QoS class")
	}
	if m.UID == "" || m.ResourceVersion == "" || m.DeletionTimestamp != "" || len(m.Finalizers) > 0 {
		r.block("missing identity, deletion in progress or finalizers")
	}
	if _, mirror := m.Annotations["kubernetes.io/config.mirror"]; mirror {
		r.Strategy = "retain-mirror"
		r.block("static Pod is managed by kubelet")
		return r
	}
	if p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" {
		r.Strategy = "terminal"
		return r
	}
	i.ownership(p, &r)
	if r.Strategy == "retain-daemonset" {
		return r
	}
	if p.Status.Phase != "Running" || p.Status.PodIP == "" || !ready(p.Status.Conditions) {
		r.block("Pod is not running and ready with an address")
	}
	if s.HostNetwork || s.HostIPC || s.HostPID || s.ShareProcessNamespace {
		r.block("host or shared namespaces")
	}
	if s.SetHostnameAsFQDN {
		r.block("fully qualified hostnames require additional sandbox identity checks")
	}
	if s.SchedulerName != "" && s.SchedulerName != "default-scheduler" || len(s.SchedulingGates) > 0 {
		r.block("custom scheduler or Pod gates")
	}
	if len(s.ReadinessGates) > 0 {
		const verified = "cmotion.blueteam.au/Verified"
		if len(s.ReadinessGates) != 1 || s.RuntimeClassName != "cmotion" || s.ReadinessGates[0].ConditionType != verified ||
			!slices.Contains(p.Status.Conditions, condition{verified, "True"}) {
			r.block("unknown or unsatisfied readiness gate")
		}
	}
	if s.RuntimeClassName != "" {
		r.block("existing RuntimeClass requires a qualified runtime adapter")
	}
	r.containers(p)
	i.placement(p, &r)
	for _, svc := range i.services {
		if svc.Metadata.Namespace == m.Namespace && len(svc.Spec.Selector) > 0 && matches(&selector{MatchLabels: svc.Spec.Selector}, m.Labels) {
			r.Services = append(r.Services, ref("Service", svc.Metadata))
			if svc.Spec.PublishNotReadyAddresses {
				r.block("Service publishes unready addresses: " + svc.Metadata.Name)
			}
		}
	}
	r.Budgets = matchingBudgets(m, i.pdbs)
	for _, b := range r.Budgets {
		if !b.Current || b.DisruptionsAllowed < 1 {
			r.block("disruption budget stale or exhausted: " + b.Name)
		}
	}
	if len(r.Budgets) > 1 {
		r.block("overlapping disruption budgets")
	}
	for _, v := range s.Volumes {
		if v.PersistentVolumeClaim == nil {
			if input, reason := describeInput(v, p); reason != "" {
				r.FileInputs = append(r.FileInputs, input)
				r.block(reason + ": " + v.Name)
				continue
			}
			r.block("non-PVC volume needs a separate restore contract: " + v.Name)
			continue
		}
		st := i.volume(p, v)
		r.Volumes = append(r.Volumes, st)
		if len(st.Blockers) > 0 {
			r.block("storage fence required: " + v.PersistentVolumeClaim.ClaimName)
		}
	}
	return r
}

func lookup(ws []workload, ns, name string) workload {
	for _, w := range ws {
		if w.Metadata.Name == name && w.Metadata.Namespace == ns {
			return w
		}
	}
	return workload{}
}
func stable(w workload) bool {
	s := w.Status
	return w.Metadata.UID != "" && w.Metadata.DeletionTimestamp == "" && s.ObservedGeneration == w.Metadata.Generation &&
		s.Replicas == w.Spec.Replicas && s.ReadyReplicas == w.Spec.Replicas && s.AvailableReplicas == w.Spec.Replicas
}
func (i inventory) ownership(p pod, r *PodPlan) {
	m := p.Metadata
	if len(m.OwnerReferences) == 0 {
		if p.Spec.RestartPolicy != "Never" {
			r.block("standalone Pod may restart on the source")
		}
		return
	}
	if len(m.OwnerReferences) != 1 || !m.OwnerReferences[0].Controller {
		r.block("ambiguous Pod ownership")
		return
	}
	o := m.OwnerReferences[0]
	if o.Kind == "DaemonSet" && o.APIVersion == "apps/v1" && o.UID != "" {
		w := lookup(i.daemons, m.Namespace, o.Name)
		r.Owners = append(r.Owners, ref(o.Kind, w.Metadata))
		if w.Metadata.UID != o.UID || w.Metadata.DeletionTimestamp != "" || !matches(w.Spec.Selector, m.Labels) {
			r.Strategy = "unresolved-daemonset"
			r.block("unverified DaemonSet owner")
			return
		}
		r.Strategy = "retain-daemonset"
		return
	}
	add := func(o owner, ws []workload) workload {
		w := lookup(ws, m.Namespace, o.Name)
		r.Owners = append(r.Owners, ref(o.Kind, w.Metadata))
		if o.APIVersion != "apps/v1" || o.UID == "" || o.UID != w.Metadata.UID || !stable(w) || !matches(w.Spec.Selector, m.Labels) {
			r.block(o.Kind + " ownership, selector or generation is stale")
		}
		return w
	}
	switch o.Kind {
	case "ReplicaSet":
		r.Strategy = "deployment-eviction"
		r.Revision = m.Labels["pod-template-hash"]
		rs := add(o, i.replicas)
		if r.Revision == "" || rs.Metadata.Labels["pod-template-hash"] != r.Revision {
			r.block("Deployment Pod template hash is unverified")
		}
		refs := rs.Metadata.OwnerReferences
		if len(refs) != 1 || !refs[0].Controller || refs[0].Kind != "Deployment" {
			r.block("ReplicaSet requires an unambiguous Deployment owner")
			return
		}
		w := add(refs[0], i.deployments)
		if w.Spec.Paused || w.Status.UpdatedReplicas != w.Spec.Replicas || rs.Spec.Replicas != w.Spec.Replicas {
			r.block("Deployment rollout in progress")
		}
		if w.Spec.Replicas != 1 {
			r.block("multiple Deployment replicas require individual identity and traffic isolation")
		}
	case "StatefulSet":
		r.Strategy = "statefulset-ordinal-eviction"
		r.Revision = m.Labels["controller-revision-hash"]
		w := add(o, i.sets)
		if w.Spec.Replicas != 1 {
			r.block("multiple StatefulSet ordinals require independent traffic and volume fences")
		}
		if !slices.ContainsFunc(i.services, func(s service) bool {
			return s.Metadata.Name == w.Spec.ServiceName && s.Metadata.Namespace == m.Namespace && s.Metadata.UID != "" && s.Metadata.DeletionTimestamp == "" && s.Spec.ClusterIP == "None" && len(s.Spec.Selector) > 0 && matches(&selector{MatchLabels: s.Spec.Selector}, m.Labels)
		}) {
			r.block("StatefulSet has no verified governing headless Service")
		}
		idx, err := strconv.Atoi(strings.TrimPrefix(m.Name, o.Name+"-"))
		if err != nil || idx < w.Spec.Ordinals.Start || idx >= w.Spec.Ordinals.Start+w.Spec.Replicas || m.Name != o.Name+"-"+strconv.Itoa(idx) ||
			m.Labels["statefulset.kubernetes.io/pod-name"] != m.Name || m.Labels["apps.kubernetes.io/pod-index"] != strconv.Itoa(idx) {
			r.block("StatefulSet ordinal or Pod identity mismatch")
		} else {
			r.Ordinal = &idx
		}
		if w.Spec.ServiceName == "" || w.Status.CurrentRevision == "" || w.Status.CurrentRevision != w.Status.UpdateRevision || m.Labels["controller-revision-hash"] != w.Status.CurrentRevision {
			r.block("StatefulSet revision or service identity is unsettled")
		}
		for _, t := range w.Spec.VolumeClaimTemplates {
			if !slices.ContainsFunc(p.Spec.Volumes, func(v volume) bool {
				return v.Name == t.Metadata.Name && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == v.Name+"-"+m.Name
			}) {
				r.block("StatefulSet claim template mismatch: " + t.Metadata.Name)
			}
		}
	default:
		r.block("unsupported controller: " + o.Kind)
	}
	if r.Strategy != "replace-standalone" {
		r.block("requires fail-closed admission of controller replacements and a UID-preconditioned eviction")
	}
}

// RetainedControllers binds each retained Pod UID to its controller UID.
// Losing or replacing a driver must be detectable even at the same count.
func (r Report) RetainedControllers(source, uid string) (map[string]string, bool) {
	if r.Evacuation == nil || source == "" || uid == "" {
		return nil, false
	}
	expected := map[string]Identity{}
	for _, p := range r.Evacuation.Retained {
		if p.Kind != "Pod" || p.UID == "" || p.Namespace == "" || p.Name == "" || expected[p.UID].UID != "" {
			return nil, false
		}
		expected[p.UID] = p
	}
	observed := map[string]string{}
	for _, p := range r.Pods {
		if p.Strategy != "retain-daemonset" {
			continue
		}
		if p.UID == "" || p.Identity != expected[p.UID] || p.From != source || p.FromUID != uid ||
			len(p.Blockers) > 0 || len(p.Owners) != 1 || p.Owners[0].Kind != "DaemonSet" ||
			p.Owners[0].UID == "" || p.Owners[0].Namespace != p.Namespace || observed[p.UID] != "" {
			return nil, false
		}
		observed[p.UID] = p.Owners[0].UID
	}
	return observed, len(observed) == len(expected)
}
