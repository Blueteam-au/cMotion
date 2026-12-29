package native

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"strings"
	"time"
)

const image = "docker.io/library/cmotion-lab:v1"

type Ref struct {
	Name, UID, Node, Container, ImageID, IP string
	Persistent                              bool
}
type pod struct {
	Metadata struct {
		Name, UID, DeletionTimestamp string
		OwnerReferences, Finalizers  []any
		Labels                       map[string]string
	}
	Spec struct {
		SchedulerName string
		NodeSelector  map[string]string
		Tolerations   []struct {
			Key, Operator, Effect string
			TolerationSeconds     *int64
		}
		NodeName, RestartPolicy, RuntimeClassName                            string
		AutomountServiceAccountToken                                         *bool
		HostNetwork, HostPID, HostIPC, ShareProcessNamespace                 bool
		Volumes                                                              []volume
		InitContainers, EphemeralContainers, ReadinessGates, SchedulingGates []any
		Affinity                                                             any
		Containers                                                           []struct {
			Name, Image                            string
			Env                                    []struct{ Name, Value string }
			Args, Command                          []string
			VolumeMounts                           []mount
			Lifecycle, LivenessProbe, StartupProbe any
			Resources                              struct{ Requests, Limits map[string]string }
			ReadinessProbe                         *struct {
				HTTPGet struct {
					Path string
					Port int
				}
			}
		}
	}
	Status struct {
		Phase, PodIP      string
		ContainerStatuses []struct {
			Ready                bool
			RestartCount         int
			ContainerID, ImageID string
			State                struct {
				Terminated *struct {
					ContainerID, FinishedAt, Reason string
					ExitCode                        int
				}
			}
		}
		Conditions []struct{ Type, Status string }
	}
}

func (p pod) validate(gateway bool) error {
	s := p.Spec
	if p.Metadata.UID == "" || p.Metadata.DeletionTimestamp != "" || len(p.Metadata.OwnerReferences)+len(p.Metadata.Finalizers) > 0 ||
		len(s.Containers) != 1 || len(s.InitContainers)+len(s.EphemeralContainers)+len(s.ReadinessGates)+len(s.SchedulingGates) != 0 ||
		s.HostNetwork || s.HostPID || s.HostIPC || s.ShareProcessNamespace || s.RuntimeClassName != "" || s.Affinity != nil ||
		s.RestartPolicy != "Never" || s.AutomountServiceAccountToken == nil || *s.AutomountServiceAccountToken {
		return errors.New("requires a standalone, tokenless, single-container lab Pod without volumes or custom lifecycle")
	}
	if len(s.Volumes) > 0 || len(s.Containers[0].VolumeMounts) > 0 {
		mounts := s.Containers[0].VolumeMounts
		if gateway || len(s.Volumes) != 1 || len(mounts) != 1 || mounts[0] != (mount{Name: "disk", MountPath: "/data"}) || s.Volumes[0].Name != "disk" || s.Volumes[0].PersistentVolumeClaim == nil || s.Volumes[0].PersistentVolumeClaim.ReadOnly || s.Volumes[0].PersistentVolumeClaim.ClaimName != "cmotion-"+s.NodeName {
			return errors.New("unsupported volume mapping")
		}
	}
	if s.SchedulerName != "" && s.SchedulerName != "default-scheduler" {
		return errors.New("custom scheduler unsupported")
	}
	for _, t := range s.Tolerations {
		if (t.Key != "node.kubernetes.io/not-ready" && t.Key != "node.kubernetes.io/unreachable") || t.Operator != "Exists" || t.Effect != "NoExecute" || t.TolerationSeconds == nil || *t.TolerationSeconds != 300 {
			return errors.New("custom tolerations unsupported")
		}
	}
	role := "agent"
	if gateway {
		role = "gateway"
	}
	c := s.Containers[0]
	if !gateway && (!maps.Equal(s.NodeSelector, map[string]string{"kubernetes.io/hostname": s.NodeName}) ||
		!maps.Equal(c.Resources.Requests, map[string]string{"cpu": "100m", "memory": "128Mi"}) || !maps.Equal(c.Resources.Limits, map[string]string{"cpu": "2", "memory": "512Mi"}) ||
		c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet.Path != "/ready" || c.ReadinessProbe.HTTPGet.Port != 8080) {
		return errors.New("lab placement, resources or readiness probe changed")
	}
	if c.Name != role || c.Image != image || len(c.Args) != 1 || c.Args[0] != role || len(c.Command) != 0 || c.Lifecycle != nil || c.LivenessProbe != nil || c.StartupProbe != nil {
		return errors.New("unsupported container template")
	}
	return nil
}
func (p pod) ref() (Ref, error) {
	r := Ref{Persistent: len(p.Spec.Volumes) > 0, Name: p.Metadata.Name, UID: p.Metadata.UID, Node: p.Spec.NodeName, IP: p.Status.PodIP}
	if p.Status.Phase != "Running" || len(p.Status.ContainerStatuses) != 1 || r.IP == "" || r.Node == "" {
		return r, errors.New("Pod is not running")
	}
	c := p.Status.ContainerStatuses[0]
	if c.RestartCount != 0 || c.ContainerID == "" || c.ImageID == "" {
		return r, errors.New("missing container identity or unexpected restart")
	}
	r.Container = c.ContainerID
	r.ImageID = c.ImageID
	return r, nil
}
func (p pod) ready() bool {
	for _, c := range p.Status.Conditions {
		if c.Type == "Ready" && c.Status == "True" {
			return true
		}
	}
	return false
}

type object = map[string]any

func template(name, node, role string, persistent bool) object {
	field := func(path string) object { return object{"fieldRef": object{"fieldPath": path}} }
	obj := object{"apiVersion": "v1", "kind": "Pod", "metadata": object{"name": name, "labels": object{"app": "motion-ledger"}},
		"spec": object{"nodeSelector": object{"kubernetes.io/hostname": node}, "restartPolicy": "Never", "automountServiceAccountToken": false,
			"containers": []object{{"name": "agent", "image": image, "imagePullPolicy": "Never", "args": []string{"agent"},
				"env":             []object{{"name": "ROLE", "value": role}, {"name": "POD_UID", "valueFrom": field("metadata.uid")}, {"name": "POD_IP", "valueFrom": field("status.podIP")}},
				"resources":       object{"requests": object{"cpu": "100m", "memory": "128Mi"}, "limits": object{"cpu": "2", "memory": "512Mi"}},
				"securityContext": object{"appArmorProfile": object{"type": "Unconfined"}, "seccompProfile": object{"type": "Unconfined"}, "capabilities": object{"add": []string{"SYS_ADMIN", "SYS_PTRACE", "CHECKPOINT_RESTORE", "NET_ADMIN", "SYS_TIME"}}},
				"readinessProbe":  object{"httpGet": object{"path": "/ready", "port": 8080}, "periodSeconds": 1, "failureThreshold": 1},
			}}}}
	if persistent {
		spec := obj["spec"].(object)
		spec["volumes"] = []object{{"name": "disk", "persistentVolumeClaim": object{"claimName": "cmotion-" + node}}}
		container := spec["containers"].([]object)[0]
		container["volumeMounts"] = []object{{"name": "disk", "mountPath": "/data"}}
		container["env"] = append(container["env"].([]object), object{"name": "LOCAL_PVC", "value": "1"})
	}
	return obj
}

type node struct {
	Metadata struct{ Labels map[string]string }
	Spec     struct {
		Unschedulable bool
		Taints        []struct{ Effect string }
	}
	Status struct {
		Conditions []struct{ Type, Status string }
		NodeInfo   struct{ Architecture, OperatingSystem, KernelVersion, ContainerRuntimeVersion, KubeletVersion string }
	}
}

func (c *controller) nodes(src, dst string) error {
	if dst == "" || src == dst {
		return errors.New("specify a different destination worker")
	}
	var prev node
	for _, name := range []string{dst, src} {
		if name == "" {
			continue
		}
		var v node
		if err := c.k.Resource(c.ctx, nil, &v, "get", "node", name); err != nil {
			return err
		}
		ready := false
		for _, cond := range v.Status.Conditions {
			if cond.Type == "Ready" && cond.Status == "True" {
				ready = true
			}
		}
		for _, t := range v.Spec.Taints {
			if t.Effect == "NoExecute" || t.Effect == "NoSchedule" {
				ready = false
			}
		}
		info := v.Status.NodeInfo
		if !ready || v.Spec.Unschedulable || v.Metadata.Labels["kubernetes.io/hostname"] != name || info.OperatingSystem != "linux" || !strings.HasPrefix(info.ContainerRuntimeVersion, "containerd://") {
			return fmt.Errorf("ineligible worker %s", name)
		}
		if name == src && info != prev.Status.NodeInfo {
			return errors.New("worker runtime, kernel, architecture or kubelet mismatch")
		}
		prev = v
	}
	var pdb struct{ Items []any }
	if err := c.k.Resource(c.ctx, nil, &pdb, "get", "pdb"); err != nil {
		return err
	}
	if len(pdb.Items) > 0 {
		return errors.New("PDBs unsupported in lab namespace")
	}
	return nil
}

func (c *controller) get(name string) (pod, error) {
	var p pod
	err := c.k.Resource(c.ctx, nil, &p, "get", "pod", name)
	return p, err
}
func (c *controller) wait(r Ref, ready bool) (Ref, error) {
	deadline := time.Now().Add(45 * time.Second)
	for {
		p, err := c.get(r.Name)
		if err != nil {
			return r, err
		}
		if p.Spec.NodeName != "" {
			if err = p.validate(false); err != nil {
				return r, err
			}
		}
		if p.Metadata.UID != r.UID || p.Spec.NodeName != "" && p.Spec.NodeName != r.Node {
			return r, errors.New("replacement UID or placement changed")
		}
		actual, err := p.ref()
		if err == nil && (!ready || p.ready()) {
			if r.Container != "" && actual != r {
				return r, errors.New("container identity changed")
			}
			return actual, nil
		}
		if time.Now().After(deadline) || p.Status.Phase == "Failed" || p.Status.Phase == "Succeeded" {
			return r, fmt.Errorf("%s failed to become available (%s)", r.Name, p.Status.Phase)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
func (c *controller) create(name, node, role string) (Ref, error) {
	var p pod
	if err := c.k.Resource(c.ctx, template(name, node, role, len(c.j.Bindings) > 0), &p, "create", "-f", "-"); err != nil {
		return Ref{}, err
	}
	reserved := Ref{Name: name, UID: p.Metadata.UID, Node: node}
	if role != "seed" {
		c.j.Target = reserved
		if err := c.save("Preparing"); err != nil {
			return reserved, err
		}
	}
	r, err := c.wait(reserved, false)
	if err == nil && r.Persistent != (len(c.j.Bindings) > 0) {
		return r, errors.New("admission changed storage")
	}
	return r, err
}

type peer struct {
	ref    Ref
	cmd    *exec.Cmd
	in     io.WriteCloser
	out    io.ReadCloser
	cancel context.CancelFunc
}

func (c *controller) connect(r Ref) (*peer, error) {
	p, err := c.get(r.Name)
	if err != nil {
		return nil, err
	}
	if err = p.validate(r.Name == "motion-gateway"); err != nil {
		return nil, err
	}
	actual, err := p.ref()
	if err != nil || actual != r {
		return nil, fmt.Errorf("identity mismatch for %s", r.Name)
	}
	ctx, cancel := context.WithCancel(c.ctx)
	cmd := c.k.Exec(ctx, r.Name)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		cancel()
		return nil, err
	}
	return &peer{r, cmd, in, out, cancel}, nil
}
func (p *peer) close() { p.in.Close(); p.cancel(); p.cmd.Wait() }
func (p *peer) call(m Message) (Message, error) {
	m.UID = p.ref.UID
	timer := time.AfterFunc(20*time.Second, p.cancel)
	defer timer.Stop()
	if err := Send(p.in, m); err != nil {
		return Message{}, err
	}
	r, err := Receive(p.out)
	if err != nil {
		return r, fmt.Errorf("%s %s: %w", p.ref.Name, m.Op, err)
	}
	if r.Error != "" {
		return r, fmt.Errorf("%s %s: %s", p.ref.Name, m.Op, r.Error)
	}
	if r.Route.UID != "" && p.ref.Name != "motion-gateway" && (r.Route.UID != p.ref.UID || r.Route.Address != p.ref.IP+":8080") {
		return r, errors.New("agent route mismatch")
	}
	return r, nil
}
