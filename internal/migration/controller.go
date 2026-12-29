package migration

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

type Owner struct {
	Node        string `json:"node"`
	Generation  string `json:"generation"`
	Fingerprint string `json:"fingerprint"`
}
type Job struct {
	PreflightFeedback *Feedback                         `json:"preflightFeedback,omitempty"`
	InitialFeedback   *Feedback                         `json:"initialFeedback,omitempty"`
	BeforeHold        *Feedback                         `json:"beforeHold,omitempty"`
	Downtime          *Downtime                         `json:"downtime,omitempty"`
	GuardHook         string                            `json:"guardHook,omitempty"`
	GuardPhase        string                            `json:"guardPhase,omitempty"`
	Pacing            *Pacing                           `json:"pacing,omitempty"`
	FinalForecast     *Forecast                         `json:"finalForecast,omitempty"`
	HugePages         map[string]HugePageTrace          `json:"hugePages,omitempty"`
	Stops             map[string]StopTrace              `json:"sourceStop,omitempty"`
	Members           map[string]map[string]memberStats `json:"members,omitempty"`
	Policy            *Policy                           `json:"policy,omitempty"`
	Rounds            []Sample                          `json:"rounds,omitempty"`
	Stop              bool                              `json:"stop,omitempty"`
	StopSignal        string                            `json:"stopSignal,omitempty"`
	Cold              bool                              `json:"coldStart,omitempty"`
	ColdRecovery      bool                              `json:"coldRecovery,omitempty"`
	ID                string                            `json:"id"`
	Name              string                            `json:"workload"`
	From              Owner                             `json:"from"`
	To                Owner                             `json:"to"`
	Phase             string                            `json:"phase"`
	Started           time.Time                         `json:"started"`
	Ended             *time.Time                        `json:"ended,omitempty"`
	Before            string                            `json:"healthDigest,omitempty"`
	Timings           map[string]int64                  `json:"durationMs"`
	Bytes             map[string]int64                  `json:"bytes"`
}
type State struct {
	Version int              `json:"version"`
	Owners  map[string]Owner `json:"owners"`
	Stopped map[string]bool  `json:"stopped,omitempty"`
	Active  *Job             `json:"active,omitempty"`
	Last    *Job             `json:"last,omitempty"`
}
type Request struct {
	HugePageMiB  map[string]int `json:"hugePageMiB,omitempty"`
	DeferRelease bool           `json:"deferRelease,omitempty"`
	Mount        int            `json:"mount,omitempty"`
	Op           string         `json:"op"`
	Round        int            `json:"round,omitempty"`
	Layer        string         `json:"layer,omitempty"`
	Final        bool           `json:"final,omitempty"`
	Signal       string         `json:"signal,omitempty"`
}
type Reply struct {
	Busy          bool                     `json:"busy,omitempty"`
	HugePages     map[string]HugePageTrace `json:"hugePages,omitempty"`
	Stops         map[string]StopTrace     `json:"sourceStop,omitempty"`
	ReadbackBytes int64                    `json:"readbackBytes,omitempty"`
	ReadbackMS    int64                    `json:"readbackMs,omitempty"`
	Error         string                   `json:"error,omitempty"`
	Identity      string                   `json:"identity,omitempty"`
	Compatibility string                   `json:"compatibility,omitempty"`
	Digest        string                   `json:"digest,omitempty"`
}
type endpoints interface {
	// The two hosts use independent streams for concurrent admission checks.
	call(node string, r Request) (Reply, error)
	copy(r Request) (stats, error)
	close()
}
type controller struct {
	observe  func(Job) (Feedback, error)
	lockFile *os.File
	armGuard func(string) error
	cfg      Config
	dir      string
	state    State
	connect  func(Job) (endpoints, error)
	hook     func(Job, string, string) error
	log      io.Writer
}

func (c *controller) saveState() error {
	return save(filepath.Join(c.dir, "state.json"), c.state)
}

func (c *controller) load() error {
	c.state = State{}
	err := read(filepath.Join(c.dir, "state.json"), &c.state)
	if errors.Is(err, os.ErrNotExist) {
		receipts, listErr := filepath.Glob(filepath.Join(c.dir, "*.json"))
		if listErr != nil || len(receipts) > 0 {
			return errors.New("missing controller journal with existing receipts, restore the authoritative state")
		}
		c.state = State{Version: version, Owners: map[string]Owner{}}
		return nil
	}
	if err != nil {
		return err
	}
	if !c.state.valid() {
		return errors.New("incompatible or invalid journal")
	}
	return nil
}

func (o Owner) valid() bool {
	return safeName.MatchString(o.Node) && safeID.MatchString(o.Generation) && containerID.MatchString(o.Fingerprint)
}

// A journal may be read after an unexpected shutdown. Never infer ownership
// from a phase alone or accept a partially initialized transaction.
func (s State) valid() bool {
	if s.Version != version || s.Owners == nil {
		return false
	}
	for name, o := range s.Owners {
		if !safeName.MatchString(name) || !o.valid() {
			return false
		}
	}
	for name, stopped := range s.Stopped {
		if !stopped || !s.Owners[name].valid() {
			return false
		}
	}
	j := s.Active
	if j == nil {
		return true
	}
	if j.Policy != nil && j.Policy.validatePolicy(true) != nil || j.Downtime != nil && (j.Policy == nil || j.Downtime.Started.IsZero()) {
		return false
	}
	if j.GuardHook != "" && (j.Policy == nil || !j.Policy.AutoRecover || j.From.Node == "" || !filepath.IsAbs(j.GuardHook)) {
		return false
	}
	if pace := j.Pacing; pace != nil && (j.Policy == nil || j.Policy.PaceDelayMS == 0 || j.From.Node == "" ||
		pace.Round < 1 || pace.Round > len(j.Rounds) || !j.Rounds[pace.Round-1].PaceNext) {
		return false
	}
	if pace := j.Pacing; pace != nil && j.Policy.PaceMaxDelayMS != 0 && (pace.Count < 1 || pace.Count > pace.Round || pace.Round >= j.Policy.MaxRounds || pace.DelayMS <= 0 ||
		pace.DelayMS > j.Policy.PaceMaxDelayMS || pace.DelayMS != j.Rounds[pace.Round-1].NextDelayMS) {
		return false
	}
	if !safeName.MatchString(j.Name) || !safeID.MatchString(j.ID) || !j.To.valid() || j.Timings == nil || j.Bytes == nil ||
		j.Started.IsZero() || j.Ended != nil || (j.Cold || j.Stop) == (j.To.Generation == j.ID) {
		return false
	}
	owner, exists := s.Owners[j.Name]
	moving := j.From != (Owner{})
	if j.Stop {
		return !moving && !j.Cold && owner == j.To && j.Phase == "stopping-owner" && validStopSignal(j.StopSignal)
	}
	if s.Stopped[j.Name] && (!j.Cold || j.Phase != "starting" && j.Phase != "cancelling-start") {
		return false
	}
	if moving && (!j.From.valid() || j.From.Node == j.To.Node || j.From.Generation == j.ID ||
		j.From.Fingerprint != j.To.Fingerprint || j.Cold) {
		return false
	}
	switch j.Phase {
	case "starting":
		return !moving && (j.Cold && owner == j.To || !j.Cold && !exists)
	case "cancelling-start":
		return !moving && j.Cold && owner == j.To && s.Stopped[j.Name]
	case "committing", "cleaning":
		return owner == j.To
	case "cold-commit":
		return j.ColdRecovery && owner == j.To
	case "cold-rollback":
		return j.ColdRecovery && moving && owner == j.From
	case "unholding":
		return moving && owner == j.From && j.Policy != nil && j.Policy.WANPipeline && j.Downtime != nil
	case "staged":
		return moving && owner == j.From && j.Policy != nil && j.Policy.StageStopped
	case "preparing", "holding", "stopping", "stopped", "restoring", "reverting":
		return moving && owner == j.From
	default:
		return false
	}
}
func (c *controller) checkpoint(phase string) error {
	j := c.state.Active
	j.Phase = phase
	if err := c.saveState(); err != nil {
		return err
	}
	if c.log != nil {
		_ = json.NewEncoder(c.log).Encode(map[string]any{"time": time.Now().UTC(), "workload": j.Name, "id": j.ID, "phase": phase})
	}
	return nil
}
func (c *controller) finish(result string) error {
	j := c.state.Active
	now := time.Now().UTC()
	j.Phase = result
	j.Ended = &now
	if err := save(filepath.Join(c.dir, j.ID+".json"), j); err != nil {
		return err
	}
	c.state.Last = j
	c.state.Active = nil
	return c.saveState()
}
func (j *Job) measure(label string, fn func() error) error {
	t := time.Now()
	err := fn()
	j.Timings[label] = time.Since(t).Milliseconds()
	return err
}
func (j *Job) transfer(e endpoints, layer string, round int, final bool) (stats, error) {
	name := layer + "-final"
	if !final {
		name = fmt.Sprintf("%s-%d", layer, round)
	}
	var s stats
	err := j.measure("transfer-"+name, func() error {
		var err error
		s, err = e.copy(Request{Layer: layer, Round: round, Final: final})
		j.recordTransfer(name, layer, &s, round > 0 && !final)
		return err
	})
	return s, err
}
func (j *Job) recordTransfer(name, layer string, s *stats, liveDelta bool) {
	j.Bytes[name] = s.Bytes
	if layer == "memory" && j.Policy != nil && j.Policy.CompressFinalMemory && (name == "memory-final" || j.Policy.WANPipeline && liveDelta) {
		j.Bytes[name+"-wire"] = s.Bytes - s.saved
	}
	if layer == "disk" {
		j.Bytes["readback-"+name] = s.ReadbackBytes
		j.Timings["readback-"+name] = s.ReadbackMS
	}
	if s.members != nil {
		if liveDelta {
			s.floorMS = j.serviceFloor(layer, s.members)
		}
		if j.Members == nil {
			j.Members = make(map[string]map[string]memberStats)
		}
		j.Members[name] = s.members
	}

}

func (j *Job) finalTransfers(e endpoints, round int, hasDisks bool) error {
	start := time.Now()
	defer func() { j.Timings["transfer-final"] = ms(time.Since(start)) }()
	if hasDisks {
		if project, ok := e.(*projectEndpoints); ok {
			disk, memory, err := project.finalTransfers(round)
			j.recordTransfer("disk-final", "disk", &disk, false)
			j.recordTransfer("memory-final", "memory", &memory, false)
			j.Timings["transfer-disk-final"] = ms(disk.Elapsed)
			j.Timings["transfer-memory-final"] = ms(memory.Elapsed)
			return err
		}
		if _, err := j.transfer(e, "disk", round, true); err != nil {
			return err
		}
	}
	_, err := j.transfer(e, "memory", round, true)
	return err
}

func (c *controller) plan(name, to string, bootstrap bool) (Job, error) {
	if c.state.Active != nil {
		return Job{}, errors.New("unfinished transaction, run recover")
	}
	if _, ok := c.cfg.Workloads[name]; !ok {
		return Job{}, errors.New("unknown workload")
	}
	if _, ok := c.cfg.Nodes[to]; !ok {
		return Job{}, errors.New("unknown target")
	}
	owner, exists := c.state.Owners[name]
	if c.state.Stopped[name] {
		return Job{}, errors.New("owner stopped for maintenance, use cold-start before moving")
	}
	if exists == bootstrap {
		return Job{}, errors.New("bootstrap is only for a new workload, move requires an owner")
	}
	fp := c.cfg.fingerprint(name)
	if exists && (owner.Fingerprint != fp || owner.Node == to || !safeID.MatchString(owner.Generation)) {
		return Job{}, errors.New("configuration changed, invalid generation or destination is already the owner")
	}
	id := uid()
	return Job{ID: id, Name: name, From: owner, To: Owner{to, id, fp}, Started: time.Now().UTC(),
		Timings: map[string]int64{}, Bytes: map[string]int64{}}, nil
}

func (c *controller) coldPlan(name string) (Job, error) {
	if c.state.Active != nil {
		return Job{}, errors.New("unfinished transaction, run recover")
	}
	owner, ok := c.state.Owners[name]
	if _, exists := c.cfg.Workloads[name]; !exists || !ok || !owner.valid() || owner.Fingerprint != c.cfg.fingerprint(name) {
		return Job{}, errors.New("no matching owner, cannot cold-start")
	}
	return Job{ID: uid(), Cold: true, Name: name, To: owner, Started: time.Now().UTC(), Timings: map[string]int64{}, Bytes: map[string]int64{}}, nil
}

func (c *controller) begin(j Job, dry bool) error {
	if j.From.Node != "" {
		p := c.cfg.Migration.forWorkload(j.Name).withHistory(j, c.state.Last)
		if p.WANPipeline && (j.From.Node != c.cfg.Node || c.cfg.Workloads[j.Name].project != nil) {
			return errors.New("wanPipeline requires a single container on the controller host")
		}
		if err := p.validate(); err != nil {
			return err
		}
		j.Policy = &p
		// A congested source should not wait for SSH, image checks,
		// reservation or device preparation to have the move declined.
		// No worker or route has changed, so a refusal needs no recovery.
		feedback, err := c.observeApplication(j)
		j.PreflightFeedback = feedback
		if err != nil {
			if dry || feedback == nil {
				return err
			}
			if c.log != nil {
				_ = json.NewEncoder(c.log).Encode(map[string]any{"time": time.Now().UTC(), "id": j.ID, "workload": j.Name, "phase": "preflight", "feedback": feedback})
			}
			c.state.Active = &j
			return errors.Join(err, c.finish("rolled-back"))
		}
	}
	e, err := c.connect(j)
	if err != nil {
		return err
	}
	defer e.close()
	if j.Stop {
		if _, err = e.call(j.To.Node, Request{Op: "health"}); err != nil {
			return err
		}
		if dry {
			return nil
		}
		c.state.Active = &j
		if err = c.checkpoint("stopping-owner"); err != nil {
			return err
		}
		return c.stopOwner(e)
	}
	// Host checks are independent. Join both before recording an active
	// job or closing either connection, even when one check fails.
	hosts := []string{j.To.Node}
	if j.From.Node != "" {
		hosts = append(hosts, j.From.Node)
	}
	var checks [2]Reply
	if err := parallel(len(hosts), func(i int) error {
		req := Request{Op: "check"}
		if hosts[i] == j.From.Node && j.Policy != nil {
			req.HugePageMiB = j.Policy.HugePageMiB
		}
		reply, err := e.call(hosts[i], req)
		checks[i] = reply
		return err
	}); err != nil {
		return err
	}
	if len(hosts) == 2 && (checks[0].Compatibility == "" || checks[0].Compatibility != checks[1].Compatibility) {
		return errors.New("host, CPU, image or runtime mismatch")
	}
	if dry {
		return nil
	}
	if j.From.Node != "" && j.Policy.AutoRecover {
		if c.armGuard == nil {
			return errors.New("missing recovery guard")
		}
		j.GuardHook = c.cfg.Hook
		if err := c.armGuard(j.ID); err != nil {
			return fmt.Errorf("arm recovery guard: %w", err)
		}
	}
	c.state.Active = &j
	if j.From.Node == "" {
		if err := c.checkpoint("starting"); err != nil {
			return err
		}
		return c.start(e)
	}
	if err := c.checkpoint("preparing"); err != nil {
		return err
	}
	return c.move(e)
}

func (c *controller) stopOwner(e endpoints) error {
	j := c.state.Active
	if err := c.hook(*j, "hold", j.To.Node); err != nil {
		return err
	}
	if _, err := e.call(j.To.Node, Request{Op: "shutdown", Signal: j.StopSignal}); err != nil {
		return err
	}
	if _, err := e.call(j.To.Node, Request{Op: "release"}); err != nil {
		return err
	}
	if c.state.Stopped == nil {
		c.state.Stopped = make(map[string]bool)
	}
	c.state.Stopped[j.Name] = true
	return c.finish("offline")
}

func (c *controller) start(e endpoints) error {
	j := c.state.Active
	op := "bootstrap"
	if j.Cold {
		op = "restart"
		if err := c.hook(*j, "hold", j.To.Node); err != nil {
			return err
		}
	}
	if _, err := e.call(j.To.Node, Request{Op: op}); err != nil {
		return err
	}
	if _, err := e.call(j.To.Node, Request{Op: "probe"}); err != nil {
		return err
	}
	return c.commit(e)
}

func (c *controller) move(e endpoints) (result error) {
	j := c.state.Active
	if j.Policy.WANPipeline {
		link, ok := e.(*cluster)
		if !ok {
			return errors.New("wanPipeline requires a direct worker pair")
		}
		link.pipeline = &wanBatch{job: j}
	}
	if j.Policy.PaceMaxDelayMS > 0 {
		defer func() {
			if !j.paceReleased() {
				result = errors.Join(result, c.unpace())
			}
		}()
	}
	src, dst := j.From.Node, j.To.Node
	w := c.cfg.Workloads[j.Name]
	if _, err := e.call(src, Request{Op: "reserve"}); err != nil {
		return err
	}
	// Source promotion and destination allocation use independent workers.
	// Join both, including partial failures, before any transfer or cleanup.
	tasks := 1
	if len(j.Policy.HugePageMiB) > 0 {
		tasks++
	}
	if err := parallel(tasks, func(i int) error {
		if i == 0 {
			_, err := e.call(dst, Request{Op: "prepare"})
			return err
		}
		return j.measure("prepareHugePages", func() error {
			reply, err := e.call(src, Request{Op: "prepare-pages", HugePageMiB: j.Policy.HugePageMiB})
			j.HugePages = reply.HugePages
			if err != nil {
				return err
			}
			for key, size := range j.Policy.HugePageMiB {
				if got := reply.HugePages[key]; got.RegionMiB != size || got.AfterKiB != int64(size)*1024 {
					return fmt.Errorf("unconfirmed huge-page preparation for %s", key)
				}
			}
			return nil
		})
	}); err != nil {
		return errors.Join(err, c.checkpoint("preparing"))
	}
	tr := newTracker(j.Name, w)
	if err := c.preCopy(e, tr); err != nil {
		return err
	}
	rounds := len(j.Rounds)
	if err := c.unpace(); err != nil {
		return err
	}
	if !j.fitsCutover(tr, time.Time{}) {
		return errors.Join(errors.New("predicted growth during readiness exceeds the cutover budget, ingress still open"), c.checkpoint("preparing"))
	}
	// Record a conservative start even if the hold reply is lost.
	j.Downtime = &Downtime{Started: time.Now()}
	if err := c.checkpoint("holding"); err != nil {
		return err
	}
	hold := time.Now()
	j.Downtime.Started = hold
	if err := j.measure("drain", func() error { return c.hook(*j, "hold", src) }); err != nil {
		return err
	}
	probeAt := time.Now()
	probe, err := e.call(src, Request{Op: "probe"})
	j.Timings["sourceProbe"] = time.Since(probeAt).Milliseconds()
	if err != nil {
		return err
	}
	j.Before = probe.Digest
	// A slow drain consumes the budget while the source is still available.
	// Reopen the source instead of starting an already over-budget freeze.
	if !j.fitsCutover(tr, hold) {
		return c.rejectFreeze(e, "holding", errors.New("ingress drain consumed the remaining cutover budget"))
	}
	if err = c.checkpoint("stopping"); err != nil {
		return err
	}
	// The durable transition itself can stall on storage. The source is
	// still live, so use the last opportunity to refuse an overrun.
	if !j.fitsCutover(tr, hold) {
		return c.rejectFreeze(e, "stopping", errors.New("journal sync consumed the remaining cutover budget"))
	}
	if err = j.measure("stop", func() error {
		reply, err := e.call(src, Request{Op: "stop", Round: rounds})
		j.Stops = reply.Stops
		return err
	}); err != nil {
		return errors.Join(err, c.checkpoint("stopping"))
	}
	if err = c.checkpoint("stopped"); err != nil {
		return err
	}
	if err = j.finalTransfers(e, rounds, w.hasDisks()); err != nil {
		return err
	}
	if _, err = e.call(src, Request{Op: "fenced"}); err != nil {
		return err
	}
	if err = c.checkpoint("restoring"); err != nil {
		return err
	}
	if j.Policy.WANPipeline {
		probe, err := e.(*cluster).restoreAndProbe()
		if err != nil {
			return err
		}
		if err := j.checkProbe(w, probe); err != nil {
			return err
		}
		j.Timings["holdToReady"] = time.Since(hold).Milliseconds()
		return c.commit(e)
	}
	if err = j.measure("restore", func() error {
		_, err := e.call(dst, Request{Op: "restore"})
		return err
	}); err != nil {
		return err
	}
	if j.Policy.StageStopped {
		if err = c.checkpoint("staged"); err != nil {
			return err
		}
		if err = j.measure("resume", func() error {
			if _, err := e.call(src, Request{Op: "fenced"}); err != nil {
				return err
			}
			_, err := e.call(dst, Request{Op: "resume-target"})
			return err
		}); err != nil {
			return err
		}
	}
	if err = c.healthy(e, dst); err != nil {
		return err
	}
	j.Timings["holdToReady"] = time.Since(hold).Milliseconds()
	return c.commit(e)
}

func (c *controller) healthy(e endpoints, node string) error {
	j := c.state.Active
	probe, err := e.call(node, Request{Op: "probe"})
	if err != nil {
		return err
	}
	return j.checkProbe(c.cfg.Workloads[j.Name], probe)
}

func (j *Job) checkProbe(w Workload, probe Reply) error {
	if (w.MatchBody || w.project != nil) && j.Before != "" && probe.Digest != j.Before {
		return errors.New("health fingerprint changed")
	}
	return nil
}

// Once the commit decision is durable, delivery of activate can be ambiguous.
// Recovery can only finish activation on the selected node, never roll back.
func (c *controller) commit(e endpoints) error {
	j := c.state.Active
	c.state.Owners[j.Name] = j.To
	delete(c.state.Stopped, j.Name)
	if err := c.checkpoint("committing"); err != nil {
		return err
	}
	return c.activate(e)
}
func (c *controller) activate(e endpoints) error {
	j := c.state.Active
	if err := j.measure("activate", func() error { return c.hook(*j, "activate", j.To.Node) }); err != nil {
		return err
	}
	j.finishDowntime()
	if err := c.checkpoint("cleaning"); err != nil {
		return err
	}
	return c.cleanup(e)
}
func (c *controller) cleanup(e endpoints) error {
	j := c.state.Active
	if j.From.Node != "" {
		if _, err := e.call(j.From.Node, Request{Op: "retire"}); err != nil {
			return err
		}
	}
	if _, err := e.call(j.To.Node, Request{Op: "release"}); err != nil {
		return err
	}
	return c.finish("committed")
}
func (c *controller) recover() error {
	j := c.state.Active
	if j == nil {
		return nil
	}
	if j.Downtime != nil && j.Downtime.Outcome == "" {
		j.Downtime.Recovered = true
	}
	if j.To.Fingerprint != c.cfg.fingerprint(j.Name) {
		return errors.New("restore original configuration before recovery")
	}
	if err := c.unpace(); err != nil {
		return err
	}
	e, err := c.connect(*j)
	if err != nil {
		return err
	}
	defer e.close()
	switch j.Phase {
	case "unholding":
		// Activation may have succeeded already. Probe liveness without
		// requiring a digest that may have advanced since the hold.
		if _, err := e.call(j.From.Node, Request{Op: "probe"}); err != nil {
			return err
		}
		return c.unholdSource(e)
	case "stopping-owner":
		return c.stopOwner(e)
	case "cold-commit", "cold-rollback":
		return c.restartOwner(e)
	case "starting":
		return c.start(e)
	case "cancelling-start":
		return c.cancelOfflineStart(e)
	case "committing":
		// Activation might already have accepted writes. Recheck fencing
		// and liveness without comparing against the old health digest.
		if j.From.Node != "" {
			if _, err := e.call(j.From.Node, Request{Op: "fenced-or-retired"}); err != nil {
				return err
			}
		}
		if _, err := e.call(j.To.Node, Request{Op: "probe"}); err != nil {
			return err
		}
		return c.activate(e)
	case "cleaning":
		// The target might have rebooted or lost its page handler after
		// activation. Keep the durable decision until it is healthy again.
		if _, err := e.call(j.To.Node, Request{Op: "probe"}); err != nil {
			return err
		}
		return c.cleanup(e)
	case "reverting":
		// The rollback activation may already have accepted writes. Replaying
		// an old RAM image could lose them even if the disk is still present.
		if _, err := e.call(j.From.Node, Request{Op: "probe"}); err != nil {
			return err
		}
		return c.reactivateSource(e)
	case "preparing", "holding", "stopping", "stopped", "restoring", "staged":
		// Keep only the inert tmpfs images until after traffic returns.
		// Discard still removes every receiver, handler and candidate disk.
		deferRelease := j.Phase != "preparing" && c.cfg.Workloads[j.Name].project != nil
		if _, err = e.call(j.To.Node, Request{Op: "discard", DeferRelease: deferRelease}); err != nil {
			return err
		}
		if _, err = e.call(j.From.Node, Request{Op: "resume"}); err != nil {
			return err
		}
		if j.Phase != "preparing" {
			if err = c.healthy(e, j.From.Node); err != nil {
				return err
			}
			if err = c.checkpoint("reverting"); err != nil {
				return err
			}
			return c.reactivateSource(e)
		}
		if _, err = e.call(j.From.Node, Request{Op: "release"}); err != nil {
			return err
		}
		return c.finish("rolled-back")
	default:
		return fmt.Errorf("unknown journal phase %q", j.Phase)
	}
}

func (c *controller) reactivateSource(e endpoints) error {
	j := c.state.Active
	if err := c.hook(*j, "activate", j.From.Node); err != nil {
		return err
	}
	j.finishDowntime()
	if c.cfg.Workloads[j.Name].project != nil {
		if _, err := e.call(j.To.Node, Request{Op: "release"}); err != nil {
			return err
		}
	}
	if _, err := e.call(j.From.Node, Request{Op: "release"}); err != nil {
		return err
	}
	return c.finish("rolled-back")
}

// The operator supplies the exact unresolved transaction ID to authorize RAM
// loss. The controller alone chooses the owner from its durable decision.
func (c *controller) recoverCold(id string) error {
	j := c.state.Active
	if j == nil || j.ID != id || j.To.Fingerprint != c.cfg.fingerprint(j.Name) {
		return errors.New("expected the current transaction ID and original configuration")
	}
	owner, exists := c.state.Owners[j.Name]
	if !exists || j.Stop || j.Phase == "starting" || j.Phase == "cancelling-start" || j.Phase == "cold-commit" || j.Phase == "cold-rollback" {
		return errors.New("run recover for this phase")
	}
	if err := c.unpace(); err != nil {
		return err
	}
	e, err := c.connect(*j)
	if err != nil {
		return err
	}
	defer e.close()
	if _, err = e.call(owner.Node, Request{Op: "check-restart"}); err != nil {
		return err
	}
	phase := "cold-rollback"
	if owner == j.To {
		phase = "cold-commit"
	}
	j.ColdRecovery = true
	if j.Downtime != nil && j.Downtime.Outcome == "" {
		j.Downtime.Recovered = true
	}
	if err = c.checkpoint(phase); err != nil {
		return err
	}
	return c.restartOwner(e)
}

func (c *controller) restartOwner(e endpoints) error {
	j := c.state.Active
	owner := c.state.Owners[j.Name]
	if err := c.hook(*j, "hold", owner.Node); err != nil {
		return err
	}
	if owner == j.From {
		if _, err := e.call(j.To.Node, Request{Op: "discard"}); err != nil {
			return err
		}
	} else if j.From.Node != "" {
		if _, err := e.call(j.From.Node, Request{Op: "fenced-or-retired"}); err != nil {
			return err
		}
	}
	if _, err := e.call(owner.Node, Request{Op: "restart-owner"}); err != nil {
		return err
	}
	if _, err := e.call(owner.Node, Request{Op: "probe"}); err != nil {
		return err
	}
	if owner == j.To {
		return c.commit(e)
	}
	if err := c.checkpoint("reverting"); err != nil {
		return err
	}
	return c.reactivateSource(e)
}
