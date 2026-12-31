// Command cmotion-runc is a restore-only OCI adapter for the isolated K3s
// experiment. Never install it as the default runtime. The standard build
// creates only the CRI pause sandbox cold. A separate qualification build
// tests a single explicit kubelet restart after the lab has ended.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/tasktree"
)

const redisImage = "docker.io/library/redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2"

// The early worker receives only the expected verified parent and stdio
// pipe identities. The controller supplies neither filenames nor commands.
type preloadRequest struct {
	Parent string `json:"parent"`
	Stdout string `json:"stdout"`
	Stderr string `json:"stderr"`
}

func (p preloadRequest) valid() bool {
	return idPattern.MatchString(p.Parent) && len(p.Stdout) <= 32 && len(p.Stderr) <= 32 &&
		pipe.MatchString(p.Stdout) && pipe.MatchString(p.Stderr) && p.Stdout != p.Stderr
}

type ticket struct {
	GuardTx      string           `json:"guardTx,omitempty"`
	Layout       string           `json:"layout,omitempty"`
	Replica      bool             `json:"replica,omitempty"`
	DirtyPages   bool             `json:"dirtyPages,omitempty"`
	ParallelCRIU string           `json:"parallelCRIU,omitempty"`
	Preload      *preloadRequest  `json:"preload,omitempty"`
	EagerCopy    bool             `json:"eagerCopy,omitempty"`
	PageBlocks   bool             `json:"pageBlocks,omitempty"`
	DirectCRI    bool             `json:"directCRI,omitempty"`
	Tree         tasktree.Receipt `json:"tree,omitzero"`
	Target       profile          `json:"target"`
	SourceUID    string           `json:"sourceUID"`
	SessionIP    string           `json:"sessionIP,omitempty"`
	Transfer     string           `json:"transfer,omitempty"`
}

func (t ticket) validate(actual profile) error {
	if t.GuardTx != "" && (!idPattern.MatchString(t.GuardTx) || t.Layout == "" || t.DirtyPages ||
		actual.Pod != "copy-"+t.GuardTx[:12] || actual.CSI || actual.LocalPV != "" || actual.ConfigDigest != "" ||
		t.Transfer != "" || t.Replica || t.DirectCRI || t.SessionIP != "") {
		return errChoice
	}
	if t.Layout != "" && (!idPattern.MatchString(t.Layout) || t.SessionIP != "" || t.Transfer != "" || t.Tree != (tasktree.Receipt{})) {
		return errLayout
	}
	if !uidPattern.MatchString(t.SourceUID) || t.SourceUID == actual.UID || t.Target != actual {
		return errors.New("missing or mismatched source identity or destination OCI contract")
	}
	trackedPV := actual.Container == "redis" && actual.SystemdCgroup && actual.Image == redisImage &&
		(actual.LocalPV == "cmotion-worker-a" || actual.LocalPV == "cmotion-worker-b")
	catalog := actual.Container == "catalog" && actual.SystemdCgroup && actual.Image == redisImage && actual.LocalPV == ""
	if t.DirtyPages && (t.Tree != (tasktree.Receipt{}) || t.SessionIP != "" || actual.CSI ||
		actual.LocalPV != "" && !trackedPV || actual.ConfigDigest != "" || actual.Container != "redis" && actual.Container != "memcached" && !catalog) {
		return errors.New("pre-dumps require a qualified standalone process or a verified local Redis volume")
	}
	if t.Preload != nil && (!t.Preload.valid() || t.ParallelCRIU == "" || t.EagerCopy) {
		return errors.New("preloading requires an immutable parent and a dedicated private reader")
	}
	if t.EagerCopy && t.ParallelCRIU == "" {
		return errors.New("eager copy requires a private parallel reader")
	}
	if t.ParallelCRIU != "" && (!parallelSupported || !idPattern.MatchString(t.ParallelCRIU) ||
		!t.PageBlocks || t.Transfer == "" || actual.Container != "redis" || actual.Image != redisImage) {
		return errors.New("parallel restore requires a tracked pair Redis transfer")
	}
	if t.PageBlocks && (!t.DirtyPages || !t.DirectCRI || !actual.SystemdCgroup) {
		return errors.New("page blocks require a tracked, isolated worker transfer")
	}
	if t.DirectCRI && t.Transfer == "" {
		return errors.New("direct observation requires a transfer ticket")
	}
	// A replica has a readiness gate and a pinned immutable ConfigMap.
	// Retain the original, disjoint contract for an isolated standalone Pod.
	if t.Replica && (!t.DirectCRI || actual.SystemdCgroup || actual.Image != redisImage ||
		actual.Container != "redis" || actual.ConfigDigest == "" ||
		!strings.HasPrefix(actual.Pod, "web-") && actual.Pod != "store-0" && actual.Pod != "store-1") {
		return errors.New("unqualified controller transfer")
	}
	if t.Transfer != "" && (!idPattern.MatchString(t.Transfer) || t.Tree != (tasktree.Receipt{}) ||
		t.SessionIP != "" || actual.CSI || actual.LocalPV != "" || (actual.ConfigDigest != "") != t.Replica ||
		actual.QoS != "Burstable" || actual.Container != "redis" && actual.Container != "memcached") {
		return errors.New("unqualified transfer")
	}
	if actual.ConfigDigest != "" && (!idPattern.MatchString(actual.ConfigDigest) || actual.Container != "redis" ||
		t.SessionIP != "" || t.Tree != (tasktree.Receipt{})) {
		return errConfig
	}
	if actual.Container == "postgres" && (actual.CSI == (actual.LocalPV != "") || t.Tree.Count != 7) {
		return errors.New("database requires its complete process tree and exactly one verified filesystem")
	}
	if t.Tree != (tasktree.Receipt{}) && (!treeSupported || !t.Tree.Valid() || t.SessionIP != "" ||
		actual.Container != "redis" && actual.Container != "postgres") {
		return errors.New("unsupported process tree or omitted task identity")
	}
	if t.SessionIP != "" && (t.SessionIP != "10.80.2.21" && t.SessionIP != "10.42.250.21" ||
		actual.Container != "redis" || actual.LocalPV != "" || actual.CSI) {
		return errors.New("unqualified TCP restore")
	}
	return nil
}
func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "cmotion-runc:", err)
		os.Exit(1)
	}
}
func invoke(args []string) error {
	return syscall.Exec(runc, append([]string{runc}, args...), os.Environ())
}
func loadSpec(id string) (spec, error) {
	if !idPattern.MatchString(id) {
		return spec{}, errors.New("invalid container ID")
	}
	data, err := os.ReadFile(filepath.Join(bundles, id, "config.json"))
	if err != nil {
		return spec{}, err
	}
	s, err := parseSpec(data, id)
	if err != nil || s.kind != "container" {
		return s, err
	}
	g, err := os.ReadFile(filepath.Join(state, s.uid, "group.json"))
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return spec{}, err
	}
	s.group, err = s.reservation(g)
	return s, err
}

func run(args []string) error {
	if len(args) == 1 && args[0] == "cmotion-check-tools" {
		return restoreTools()
	}
	if len(args) == 5 && args[0] == "cmotion-restore-status" {
		proof := release{UID: args[1], ID: args[2], Tx: args[3], Digest: args[4]}
		obs, err := proof.inspectChoice(state)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(obs)
	}
	if len(args) == 6 && args[0] == "cmotion-restore-choice" {
		proof := release{UID: args[1], ID: args[2], Tx: args[3], Digest: args[4]}
		result, err := proof.choose(state, args[5])
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if len(args) == 5 && args[0] == "cmotion-await-preload" {
		return awaitPreload(args[1], args[2], args[3], args[4])
	}
	if len(args) == 5 && args[0] == "cmotion-release" {
		proof := release{UID: args[1], ID: args[2], Tx: args[3], Digest: args[4]}
		result, err := proof.installAndObserve()
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if len(args) == 4 && args[0] == "cmotion-observe" {
		result, err := observe(args[1], args[2], args[3])
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if len(args) == 3 && args[0] == "cmotion-profile" {
		s, err := loadSpec(args[1])
		if err != nil {
			return err
		}
		p, err := s.sourceProfile(args[1], args[2])
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(p)
	}
	if len(args) == 3 && slices.Contains([]string{"cmotion-send", "cmotion-receive", "cmotion-send-tracked", "cmotion-receive-tracked", "cmotion-send-pages", "cmotion-receive-pages",
		"cmotion-send-tracked-pages", "cmotion-receive-tracked-pages", "cmotion-send-bulk", "cmotion-receive-bulk", "cmotion-send-verity", "cmotion-receive-verity",
		"cmotion-send-packed", "cmotion-receive-packed", "cmotion-send-primed", "cmotion-receive-primed"}, args[0]) {
		return transfer(args[0], args[1], args[2], os.Stdin, os.Stdout)
	}
	n, err := shimOperation(args)
	if err != nil {
		return err
	}
	globals, op, options := args[:n:n], args[n], args[n+1:]
	switch op {
	case "delete", "state", "kill", "exec", "events", "ps", "update", "pause", "resume", "checkpoint":
		return invoke(args)
	case "create", "start":
	default:
		return errors.New("unsupported shim operation")
	}
	id := args[len(args)-1]
	dir := filepath.Join(bundles, id)
	if op == "create" && (len(options) != 5 || options[0] != "--bundle" || options[1] != dir || options[2] != "--pid-file" || options[3] != filepath.Join(dir, "init.pid")) ||
		op == "start" && len(options) != 1 {
		return errors.New("unexpected bundle or PID file")
	}
	s, err := loadSpec(id)
	if err != nil {
		return err
	}
	group, err := s.cgroup(id)
	if err != nil || group.Systemd != (globals[len(globals)-1] == "--systemd-cgroup") {
		return errors.New("shim cgroup driver differs from OCI bundle")
	}
	if s.kind == "sandbox" {
		return invoke(args)
	}
	p, err := s.fingerprint(id)
	if err != nil {
		return err
	}
	t, err := s.ticket()
	if errors.Is(err, os.ErrNotExist) && op == "create" {
		// Keep an explicit, node-private refusal receipt. Kubelet can
		// otherwise collapse different failures into the same StartError.
		if err := os.WriteFile(filepath.Join(state, s.uid+".unreserved"), []byte(id), 0600); err != nil {
			return err
		}
		return errors.New("no runtime reservation for this Pod UID")
	}
	if err != nil {
		return err
	}
	if err = t.validate(p); err != nil {
		return err
	}
	if handled, err := s.postExit(op, id, t); err != nil {
		return err
	} else if handled {
		return invoke(args)
	}
	if t.SessionIP != "" {
		// The TCP trial has its own isolated virtual link. A general Pod
		// address is owned by the CNI and cannot be moved by this handler.
		serial, err := os.ReadFile("/sys/block/vda/serial")
		if (err != nil || !slices.Contains([]string{"cmotion-guest-a", "cmotion-guest-b"}, strings.TrimSpace(string(serial)))) && !pairSession(t) {
			return errors.New("TCP restore requires a qualified isolated lab network")
		}
	}
	if op == "create" {
		if err := restoreTools(); err != nil {
			return err
		}
		return s.create(id, globals, options, t)
	}
	if t.Transfer != "" {
		if err = checkRelease(s.dir(), s.uid, id, t.Transfer); err != nil {
			return err
		}
	}
	return s.start(id, globals, t)
}

// The staging directory is root-only tmpfs, provisioned by a trusted node
// operator before releasing the Pod scheduling gate. A failed create consumes
// the ticket too. The controller must prove cleanup before any new attempt.
func (s spec) create(id string, globals, options []string, t ticket) error {
	d := s.dir()
	if t.ParallelCRIU != "" {
		if !absent(filepath.Join(d, "restore.log")) {
			return errChain
		}
		if err := parallelTools(t.ParallelCRIU, t.EagerCopy); err != nil {
			return err
		}
	}
	if err := os.Mkdir(filepath.Join(d, "claimed"), 0700); err != nil {
		return err
	}
	if t.Layout != "" {
		if err := os.WriteFile(filepath.Join(d, "claimed", "layout"), []byte(t.Layout), 0600); err != nil {
			return err
		}
	}
	guard := s.guard(id, t)
	if t.GuardTx != "" {
		if err := recordClaim(d, guard); err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(d, "claimed", "id"), []byte(id), 0600); err != nil {
		return err
	}
	imageDir := filepath.Join(d, "images")
	if t.Preload != nil {
		// The directory passed to runc has no inventory or final image.
		// The private CRIU service worker must pass awaitImage before
		// it can open the actual checkpoint.
		if err := preparePreload(state, id, t); err != nil {
			return err
		}
		imageDir = filepath.Join(d, "preload")
	} else if err := s.awaitImage(id, t); err != nil {
		return err
	}
	// Kubelet may have published this directory before the checkpoint
	// arrived. Recheck it after the wait and again at OCI start.
	if config := t.Target.ConfigDigest; config != "" {
		if actual, err := configAt(s.uid); err != nil || actual != config {
			return errConfig
		}
	}
	if s.group != nil {
		if err := s.group.ready(filepath.Dir(d), s.sandbox); err != nil {
			return err
		}
	}
	if err := os.WriteFile(s.conf(), []byte("leave-stopped\n"), 0600); err != nil {
		return err
	}
	s.annotations["org.criu.config"] = s.conf()
	data, err := json.Marshal(s.raw)
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(bundles, id, "config.json"), data, 0600); err != nil {
		return err
	}
	next := append([]string{}, globals...)
	next = append(next, "restore", "--detach", "--manage-cgroups-mode", "ignore", "--image-path", imageDir, "--work-path", d)
	if t.SessionIP != "" {
		next = append(next, "--tcp-established")
	}
	return invoke(append(next, options...))
}

// Normal create and the early worker both require this check. A ready
// preload never substitutes for a sealed final image and its permit.
func (s spec) awaitImage(id string, t ticket) error {
	d := s.dir()
	guard := s.guard(id, t)
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(d, "cancel")); !errors.Is(err, os.ErrNotExist) {
			return errors.New("restore cancelled")
		}
		var err error
		if t.GuardTx != "" {
			err = checkChoice(d, guard)
		}
		if err == nil {
			err = t.verifyCheckpoint(d)
		}
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if time.Now().After(deadline) {
			return errors.New("no sealed checkpoint")
		}
		// For a single-use release the staged checkpoint and the permit
		// arrive together while the source is already frozen.
		if t.Transfer != "" {
			time.Sleep(3 * time.Millisecond)
		} else {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if t.Transfer != "" {
		if err := checkRelease(d, s.uid, id, t.Transfer); err != nil {
			return err
		}
	}
	if t.EagerCopy || t.Preload != nil {
		// Only map an immutable, verified parent. Recheck after restore
		// while the process is still stopped, before accepting the log.
		if _, err := initialSize(d); err != nil {
			return err
		}
	}
	return nil
}

func (s spec) start(id string, globals []string, t ticket) error {
	tree := t.Tree
	d := s.dir()
	claimed, err := os.ReadFile(filepath.Join(d, "claimed", "id"))
	if err != nil || string(claimed) != id || s.annotations["org.criu.config"] != s.conf() {
		return errors.New("unclaimed restore")
	}
	// A later migration must not apply the one-time restore options on dump.
	if err = os.WriteFile(s.conf(), nil, 0600); err != nil {
		return err
	}
	pid, err := os.ReadFile(filepath.Join(bundles, id, "init.pid"))
	if err != nil {
		return err
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(pid)))
	if err != nil || n < 2 {
		return errors.New("invalid init PID")
	}
	if err = s.checkStopped(id, n, tree.Count); err != nil {
		return err
	}
	if _, err = os.Stat(filepath.Join(d, "cancel")); !errors.Is(err, os.ErrNotExist) {
		return errors.New("restore cancelled")
	}
	if err := checkChoice(d, s.guard(id, t)); err != nil {
		return err
	}
	if t.ParallelCRIU != "" {
		if err := confirmFill(d, id, t); err != nil {
			return err
		}
	}
	if err := s.confirmLayout(t, id, n); err != nil {
		return err
	}
	if err = os.Mkdir(filepath.Join(d, "started"), 0700); err != nil {
		return err
	}
	if tree.Count > 0 {
		return s.resumeTree(id, n, tree)
	}
	// Use runc's identity-checked signal path, never a bare PID from a file.
	return invoke(append(globals, "kill", id, "CONT"))
}

func (s spec) checkStopped(id string, pid int, count int) error {
	dir := fmt.Sprintf("/proc/%d", pid)
	status, err := os.ReadFile(dir + "/status")
	if err != nil {
		return err
	}
	if err := s.checkStatus(string(status), os.Getppid()); err != nil {
		return err
	}
	leaf, err := s.cgroup(id)
	path := leaf.Kernel
	if err != nil {
		return err
	}
	cg, err := os.ReadFile(dir + "/cgroup")
	if err != nil || strings.TrimSpace(string(cg)) != "0::"+path {
		return errors.New("wrong restored cgroup")
	}
	procs, err := os.ReadFile("/sys/fs/cgroup" + path + "/cgroup.procs")
	if err != nil || count == 0 && strings.TrimSpace(string(procs)) != strconv.Itoa(pid) ||
		count > 0 && len(strings.Fields(string(procs))) != count {
		return errors.New("unexpected restored process membership")
	}
	linux := s.raw["linux"].(object)
	for _, v := range linux["namespaces"].([]any) {
		n := v.(object)
		if path, ok := n["path"].(string); ok {
			want, e1 := os.Stat(path)
			got, e2 := os.Stat(dir + "/ns/" + filepath.Base(path))
			if e1 != nil || e2 != nil || !os.SameFile(want, got) {
				return errors.New("restored process is outside the destination sandbox")
			}
		}
	}
	return nil
}

func statusFields(status string) map[string]string {
	fields := map[string]string{}
	for _, line := range strings.Split(status, "\n") {
		key, v, _ := strings.Cut(line, ":")
		fields[key] = strings.TrimSpace(v)
	}
	return fields
}

func (s spec) checkStatus(status string, parent int) error {
	fields := statusFields(status)
	if fields["State"] != "T (stopped)" || !strings.HasSuffix(fields["NSpid"], "\t1") ||
		fields["PPid"] != strconv.Itoa(parent) {
		return errors.New("restored init is not stopped under the destination shim")
	}
	return s.checkCredentials(fields)
}

func (s spec) checkCredentials(fields map[string]string) error {
	uid, gid, err := s.credentials()
	if err != nil || fields["NoNewPrivs"] != "1" || !slices.Equal(strings.Fields(fields["Uid"]), []string{uid, uid, uid, uid}) ||
		!slices.Equal(strings.Fields(fields["Gid"]), []string{gid, gid, gid, gid}) {
		return errors.New("restored credentials differ from OCI contract")
	}
	for _, name := range []string{"CapEff", "CapInh", "CapPrm", "CapAmb", "CapBnd"} {
		if fields[name] != "0000000000000000" {
			return errors.New("unexpected restored capabilities")
		}
	}
	return nil
}

// Hash an unambiguous sorted sequence of (name, length, bytes). Images are
// private node inputs. Never follow links or accept device files.
func digest(dir string) (string, error) { return flatDigest(dir, false, false) }

func flatDigest(dir string, skipParent, pageBlocks bool) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	inventory := false
	for _, e := range entries {
		if skipParent && e.Name() == "parent" {
			continue
		}
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			return "", errors.New("unexpected checkpoint entry")
		}
		if e.Name() == "inventory.img" && info.Size() > 0 {
			inventory = true
		}
		fmt.Fprintf(h, "%d:%s:%d:", len(e.Name()), e.Name(), info.Size())
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			return "", err
		}
		if pageBlocks && e.Name() == "pages-1.img" {
			err = writePageDigests(h, f, info.Size())
			f.Close()
			if err != nil {
				return "", err
			}
			continue
		}
		n, err := io.Copy(h, f)
		f.Close()
		if err != nil || n != info.Size() {
			return "", errors.New("incomplete checkpoint file")
		}
	}
	if !inventory {
		return "", errors.New("missing checkpoint inventory")
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}
