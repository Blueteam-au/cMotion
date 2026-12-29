package native

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
)

type journal struct {
	Service                                    serviceRef
	DatabaseBytes                              int
	DatabaseDigest                             string
	Bindings                                   []Binding
	FinalDiskBytes                             int64
	DiskDigest                                 string
	DumpMS, RestoreMS, ReadinessMS             int64
	Phase, Tx                                  string
	Source, Target, Gateway                    Ref
	Started, Held                              time.Time
	State                                      Witness
	Rounds                                     []migration.Sample
	FinalBytes, HoldMS, DurationMS, RecoveryMS int64
}
type controller struct {
	ctx  context.Context
	k    kube.Kubectl
	path string
	j    journal
}

func (c *controller) save(phase string) error {
	c.j.Phase = phase
	return migration.SaveJournal(c.path, c.j)
}
func (c *controller) load() error {
	b, err := os.ReadFile(c.path)
	if err != nil {
		return err
	}
	var saved journal
	if err = json.Unmarshal(b, &saved); err != nil {
		return err
	}
	if len(saved.Tx) != 24 || strings.Trim(saved.Tx, "0123456789abcdef") != "" || saved.Source.UID == "" || saved.Gateway.UID == "" {
		return errors.New("invalid native journal identity")
	}
	c.j = saved
	return nil
}
func (c *controller) done(phase string) error {
	c.j.DurationMS = time.Since(c.j.Started).Milliseconds()
	if err := c.save(phase); err != nil {
		return err
	}
	return migration.SaveJournal(filepath.Join(filepath.Dir(c.path), c.j.Tx+".json"), c.j)
}
func Run(ctx context.Context, k kube.Kubectl, cmd kube.Command, dir string, volumes bool, out io.Writer) error {
	name := strings.TrimPrefix(cmd.Name, "pod/")
	if k.Namespace != "cmotion-lab" || dir == "" || !kube.ValidName(name) || !cmd.Wait || cmd.Profile != "" || cmd.MaxPauseMS != 0 || cmd.Action == "evacuate" {
		return errors.New("native experiment requires -n cmotion-lab --journal DIR, a lab Pod and synchronous operation without host tuning flags")
	}
	if cmd.Action != "recover" && !kube.ValidName(cmd.To) {
		return errors.New("specify a lab worker with --to")
	}
	if cmd.Action == "recover" && (cmd.To != "" || cmd.DryRun) {
		return errors.New("recover uses only the recorded decision")
	}
	lock, err := migration.LockController(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	c := &controller{ctx: ctx, k: k, path: filepath.Join(dir, "native.json")}
	err = c.load()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if cmd.Action == "recover" {
		if c.j.Source.Name != name || c.j.Tx == "" {
			return errors.New("no matching transaction")
		}
		err = c.recover()
	} else if cmd.Action == "seed" {
		if err == nil || cmd.DryRun {
			return errors.New("seed requires a fresh lab journal and explicit execution")
		}
		if volumes {
			c.j.Bindings, err = c.bindings()
			if err != nil {
				return err
			}
		}
		err = c.seed(name, cmd.To)
	} else {
		if err != nil {
			return errors.New("native journal missing, refusing to infer ownership")
		}
		if c.j.Phase != "Owned" && c.j.Phase != "Committed" && c.j.Phase != "RolledBack" {
			return errors.New("unfinished migration, recover it first")
		}
		owner := c.j.Source
		if c.j.Phase == "Committed" {
			owner = c.j.Target
		}
		if owner.Name != name {
			return fmt.Errorf("journal owner is pod/%s", owner.Name)
		}
		if err = c.nodes(owner.Node, cmd.To); err != nil {
			return err
		}
		if volumes != owner.Persistent || volumes != (len(c.j.Bindings) > 0) {
			return errors.New("storage mismatch, use --include-volumes exactly for the local PVC lab")
		}
		if volumes {
			if _, err = c.bindings(owner); err != nil {
				return err
			}
		}
		if err = c.check(owner); err != nil {
			return err
		}
		if cmd.DryRun || cmd.Action == "check" {
			return json.NewEncoder(out).Encode(object{"result": "eligible for sandbox preparation", "source": owner, "destination": cmd.To})
		}
		if cmd.Action != "move" {
			return errors.New("invalid native action")
		}
		c.j = journal{Service: c.j.Service, Bindings: c.j.Bindings, State: c.j.State, Source: owner, Gateway: c.j.Gateway, Tx: Nonce()[:24], Started: time.Now()}
		if err = c.move(cmd.To); err != nil {
			// Reload after any ambiguous sync. Never undo a recorded commit.
			original := err
			if loadErr := c.load(); loadErr != nil {
				return errors.Join(err, loadErr)
			}
			if c.j.Phase == "Preparing" || c.j.Phase == "Copying" || c.j.Phase == "Holding" || c.j.Phase == "Restoring" {
				recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
				defer cancel()
				c.ctx = recovery
				err = errors.Join(original, c.recover())
			}
		}
	}
	if e := json.NewEncoder(out).Encode(c.j); e != nil {
		return errors.Join(err, e)
	}
	return err
}
func (c *controller) seed(name, dst string) error {
	if err := c.nodes("", dst); err != nil {
		return err
	}
	p, err := c.get("motion-gateway")
	if err != nil {
		return err
	}
	g, err := p.ref()
	if err != nil {
		return err
	}
	gate, err := c.connect(g)
	if err != nil {
		return err
	}
	defer gate.close()
	gs, err := gate.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	if gs.Route.UID != "" {
		return errors.New("gateway already initialized")
	}
	c.j.Gateway = g
	if err = c.checkService(); err != nil {
		return err
	}
	source, err := c.create(name, dst, "seed")
	if err != nil {
		return err
	}
	c.j = journal{Service: c.j.Service, Bindings: c.j.Bindings, Tx: Nonce()[:24], Started: time.Now(), Source: source, Gateway: g}
	if err = c.save("Seeding"); err != nil {
		return err
	}
	a, err := c.connect(source)
	if err != nil {
		return err
	}
	defer a.close()
	r, err := a.call(Message{Op: "seed", Tx: c.j.Tx})
	if err != nil {
		return err
	}
	if !r.Ready || !r.State.Valid() || r.State.Persistent != source.Persistent {
		return errors.New("seed unhealthy")
	}
	if _, err = c.wait(source, true); err != nil {
		return err
	}
	c.j.State = r.State
	if _, err = gate.call(Message{Op: "activate", Tx: c.j.Tx, Route: r.Route}); err != nil {
		return err
	}
	return c.done("Owned")
}

func (c *controller) check(owner Ref) error {
	if err := c.checkService(); err != nil {
		return err
	}
	if _, err := c.wait(owner, true); err != nil {
		return err
	}
	source, err := c.connect(owner)
	if err != nil {
		return err
	}
	defer source.close()
	gate, err := c.connect(c.j.Gateway)
	if err != nil {
		return err
	}
	defer gate.close()
	s, err := source.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	g, err := gate.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	if !s.Ready || !g.Ready || !s.State.Valid() || s.State.ID != c.j.State.ID || s.Route != g.Route || s.Tx != "" {
		return errors.New("source or gateway ownership mismatch")
	}
	return nil
}

func (c *controller) move(dst string) error {
	j := &c.j
	j.Target = Ref{Name: "ledger-" + j.Tx[:12], Node: dst}
	if err := c.save("Preparing"); err != nil {
		return err
	}
	guard, err := c.arm()
	if err != nil {
		return err
	}
	defer guard.Close()
	target, err := c.create(j.Target.Name, dst, j.Tx)
	if err != nil {
		return err
	}
	j.Target = target
	if err = c.save("Copying"); err != nil {
		return err
	}
	if target.ImageID != j.Source.ImageID {
		return errors.New("different resolved images")
	}
	a, err := c.connect(j.Source)
	if err != nil {
		return err
	}
	defer a.close()
	b, err := c.connect(target)
	if err != nil {
		return err
	}
	defer b.close()
	gate, err := c.connect(j.Gateway)
	if err != nil {
		return err
	}
	defer gate.close()
	src, err := a.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	dest, err := b.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	g, err := gate.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	if src.State.ID != j.State.ID || src.State.Persistent != target.Persistent || !src.Ready || !src.State.Valid() || src.Build == "" || src.Build != dest.Build || dest.Ready || g.Route != src.Route || !g.Ready {
		return errors.New("incompatible runtime or gateway")
	}
	if _, err = a.call(Message{Op: "begin", Tx: j.Tx}); err != nil {
		return err
	}
	base := dest.Disk
	policy := migration.Policy{Profile: "maintenance"}
	start := time.Now()
	for {
		t := time.Now()
		r, err := a.call(Message{Op: "copy", Tx: j.Tx, Disk: base})
		if err != nil {
			return err
		}
		staged, e := b.call(Message{Op: "stage", Tx: j.Tx, Image: r.Image, Disk: r.Disk})
		base = staged.Disk
		if err = e; err != nil {
			return err
		}
		sample := policy.PodPass(j.Rounds, r.Bytes, int64(len(r.Disk.Data)), time.Since(t), time.Since(start))
		j.Rounds = append(j.Rounds, sample)
		if err = c.save("Copying"); err != nil {
			return err
		}
		if sample.Decision == "cutover" {
			break
		}
		if sample.Decision != "baseline" && sample.Decision != "continue" {
			return fmt.Errorf("pre-copy refused: %s", sample.Decision)
		}
	}
	if err = c.nodes(j.Source.Node, dst); err != nil {
		return err
	}
	if _, err = c.wait(j.Source, true); err != nil {
		return err
	}
	if _, err = c.wait(target, false); err != nil {
		return err
	}
	if target.Persistent {
		if _, err = c.bindings(j.Source, target); err != nil {
			return err
		}
	}
	if err = c.checkService(); err != nil {
		return err
	}
	j.Held = time.Now()
	if err = c.save("Holding"); err != nil {
		return err
	}
	if _, err = gate.call(Message{Op: "hold", Tx: j.Tx, Route: src.Route}); err != nil {
		return err
	}
	t := time.Now()
	final, err := a.call(Message{Op: "stop", Tx: j.Tx, Disk: base})
	j.DumpMS = time.Since(t).Milliseconds()
	if err != nil {
		return err
	}
	if !final.Stopped || !final.State.Valid() || final.State.ID != src.State.ID || final.State.Count < src.State.Count {
		return errors.New("unverified source fence or inconsistent process state")
	}
	j.State = final.State
	j.FinalBytes = final.Bytes
	j.FinalDiskBytes = int64(len(final.Disk.Data))
	j.DiskDigest = final.Disk.Digest
	j.DatabaseBytes = len(final.Database)
	j.DatabaseDigest = final.DatabaseDigest
	if target.Persistent && (j.DatabaseBytes == 0 || Hash(final.Database) != j.DatabaseDigest) {
		return errors.New("missing or corrupt SQLite snapshot")
	}
	if err = c.save("Restoring"); err != nil {
		return err
	}
	t = time.Now()
	restored, err := b.call(Message{Op: "restore", Tx: j.Tx, Image: final.Image, State: j.State, Disk: final.Disk, Database: final.Database, DatabaseDigest: j.DatabaseDigest})
	j.RestoreMS = time.Since(t).Milliseconds()
	if err != nil {
		return err
	}
	if restored.State != j.State || restored.Disk.Digest != j.DiskDigest || restored.DatabaseDigest != j.DatabaseDigest {
		return errors.New("continuity verification failed")
	}
	r, err := b.call(Message{Op: "enable", Tx: j.Tx})
	if err != nil {
		return err
	}
	if !r.Ready || r.State != j.State {
		return errors.New("candidate not ready")
	}
	t = time.Now()
	if _, err = c.wait(target, true); err != nil {
		return err
	}
	j.ReadinessMS = time.Since(t).Milliseconds()
	fence, err := a.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	if !fence.Stopped || fence.Ready || fence.Tx != j.Tx {
		return errors.New("source fence lost")
	}
	if err = c.save("Commit"); err != nil {
		return err
	}
	if _, err = gate.call(Message{Op: "activate", Tx: j.Tx, Route: r.Route}); err != nil {
		return err
	}
	j.HoldMS = time.Since(j.Held).Milliseconds()
	if err = c.save("Activated"); err != nil {
		return err
	}
	if err = c.retire(j.Source); err != nil {
		return err
	}
	return c.done("Committed")
}

// Before a hold the receiver has never been sent a restore request. Accept
// kubelet-confirmed failure of that exact disposable sandbox only. A Lost
// node or unknown status after handoff must never authorize a resume.
func (j journal) failedStandby(p pod, r Ref) bool {
	if j.Phase != "Copying" || !j.Held.IsZero() || r != j.Target || r.UID == "" || r.Container == "" ||
		p.Metadata.UID != r.UID || p.Metadata.DeletionTimestamp != "" || p.Spec.NodeName != r.Node ||
		p.Spec.RestartPolicy != "Never" || p.Status.Phase != "Failed" || len(p.Status.ContainerStatuses) != 1 {
		return false
	}
	status := p.Status.ContainerStatuses[0]
	term := status.State.Terminated
	return status.RestartCount == 0 && term != nil && term.ContainerID == r.Container && term.FinishedAt != "" && term.ExitCode != 0 && (term.Reason == "Error" || term.Reason == "OOMKilled")
}

func (c *controller) retire(r Ref) error {
	p, err := c.get(r.Name)
	if err != nil {
		return err
	}
	if p.Metadata.UID != r.UID {
		return errors.New("retirement UID changed")
	}
	if p.Status.Phase == "Succeeded" || c.j.failedStandby(p, r) {
		return nil
	}
	peer, err := c.connect(r)
	if err != nil {
		return err
	}
	defer peer.close()
	_, retireErr := peer.call(Message{Op: "retire", Tx: c.j.Tx})
	deadline := time.Now().Add(15 * time.Second)
	for {
		p, err = c.get(r.Name)
		if err != nil {
			return err
		}
		if p.Metadata.UID != r.UID {
			return errors.New("retirement UID changed")
		}
		if p.Status.Phase == "Succeeded" || c.j.failedStandby(p, r) {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.Join(retireErr, errors.New("retirement unconfirmed"))
		}
		time.Sleep(150 * time.Millisecond)
	}
}

// A lost create response can leave an empty Pod behind. Recover only the
// scheduled Pod with our exact transaction environment and server identity.
func (c *controller) findStandby() error {
	j := &c.j
	var list struct{ Items []pod }
	if err := c.k.Resource(c.ctx, nil, &list, "get", "pods"); err != nil {
		return err
	}
	for _, p := range list.Items {
		if p.Metadata.Name != "ledger-"+j.Tx[:12] {
			continue
		}
		if j.Target.UID != "" && j.Target.UID != p.Metadata.UID {
			return errors.New("standby UID changed")
		}
		if len(p.Spec.Containers) != 1 {
			return errors.New("unexpected standby template")
		}
		matched := false
		for _, e := range p.Spec.Containers[0].Env {
			if e.Name == "ROLE" && e.Value == j.Tx {
				matched = true
			}
		}
		if !matched {
			return errors.New("unexpected standby role")
		}
		j.Target.UID = p.Metadata.UID
		r, err := c.wait(j.Target, false)
		if err != nil {
			return err
		}
		j.Target = r
		return c.save("Copying")
	}
	if j.Target.UID != "" {
		return errors.New("scheduled standby disappeared")
	}
	return nil
}

func (c *controller) recover() error {
	start := time.Now()
	j := &c.j
	commit := false
	switch j.Phase {
	case "Owned", "RolledBack", "Committed":
		return nil
	case "Commit", "Activated":
		commit = true
	case "Preparing", "Copying", "Holding", "Restoring":
	default:
		return errors.New("unknown or incomplete initialization, manual inspection required")
	}
	if j.Phase == "Preparing" {
		if err := c.findStandby(); err != nil {
			return err
		}
	}
	if len(j.Bindings) > 0 {
		if _, err := c.bindings(j.Source, j.Target); err != nil {
			return err
		}
	}
	owner, discard := j.Source, j.Target
	if commit {
		owner, discard = j.Target, j.Source
	}
	a, err := c.connect(owner)
	if err != nil {
		return err
	}
	defer a.close()
	gate, err := c.connect(j.Gateway)
	if err != nil {
		return err
	}
	defer gate.close()
	g, err := gate.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	if g.Ready && g.Route.UID != owner.UID || !g.Ready && (g.Tx != j.Tx || g.Route.UID != j.Source.UID) {
		return errors.New("gateway conflicts with recovery decision")
	}
	if !commit && discard.UID != "" {
		if err := c.retire(discard); err != nil {
			return err
		}
	}
	r, err := a.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	if !commit && r.Tx == j.Tx {
		r, err = a.call(Message{Op: "resume", Tx: j.Tx})
		if err != nil {
			return err
		}
	}
	if !r.Ready || !r.State.Valid() || j.State.ID != "" && r.State.ID != j.State.ID {
		return errors.New("cannot verify recovery owner")
	}
	if _, err = c.wait(owner, true); err != nil {
		return err
	}
	g, err = gate.call(Message{Op: "status"})
	if err != nil {
		return err
	}
	if !g.Ready {
		if j.Phase == "Activated" {
			return errors.New("activated gateway unexpectedly held")
		}
		if j.Phase == "Commit" || j.Phase == "Restoring" {
			if j.State != r.State || j.DiskDigest != r.Disk.Digest {
				return errors.New("recovery witness differs at held gateway")
			}
		}
		if commit {
			source, err := c.connect(discard)
			if err != nil {
				return err
			}
			defer source.close()
			fence, err := source.call(Message{Op: "status"})
			if err != nil {
				return err
			}
			if fence.Tx != j.Tx || !fence.Stopped || fence.Ready {
				return errors.New("cannot verify committed source fence")
			}
		}

		if g.Tx != j.Tx || g.Route.UID != j.Source.UID {
			return errors.New("unexpected held route")
		}
		if _, err = gate.call(Message{Op: "activate", Tx: j.Tx, Route: r.Route}); err != nil {
			return err
		}
		if !j.Held.IsZero() {
			j.HoldMS = time.Since(j.Held).Milliseconds()
		}
	} else if g.Route != r.Route {
		return errors.New("active route conflicts with journal")
	}
	if commit && g.Ready && j.HoldMS == 0 {
		// An activation acknowledgement was lost. Do not report a zero hold.
		j.HoldMS = -1
	}
	if commit {
		if err = c.retire(discard); err != nil {
			return err
		}
	}
	j.RecoveryMS = time.Since(start).Milliseconds()
	if commit {
		return c.done("Committed")
	}
	j.State = r.State
	return c.done("RolledBack")
}
