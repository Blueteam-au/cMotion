// Package migration implements the cMotion controller and worker.
package migration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

const base = "/var/lib/c4-migrate"

type handoff struct {
	MaxInFlight int    `json:"maxInFlight,omitempty"`
	Round       int    `json:"round,omitempty"`
	HealthPath  string `json:"healthPath,omitempty"`
	DelayMS     int64  `json:"delayMs,omitempty"`
	LeaseMS     int64  `json:"leaseMs,omitempty"`
	Version     int    `json:"version"`
	ID          string `json:"id"`
	Workload    string `json:"workload"`
	Event       string `json:"event"`
	Source      string `json:"source"`
	Target      string `json:"target"`
	Node        string `json:"node"`
	Address     string `json:"address"`
	Port        int    `json:"port"`
}
type ack struct {
	Version int    `json:"version"`
	ID      string `json:"id"`
	Event   string `json:"event"`
	Node    string `json:"node"`
	OK      bool   `json:"ok"`
}

func checkHook(path string) error {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0100 == 0 {
		return errors.New("missing or non-executable handoff hook")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || int(stat.Uid) != os.Geteuid() || info.Mode().Perm()&0022 != 0 {
		return errors.New("handoff hook must be root-owned and not writable by group or others")
	}
	return nil
}

func hookCommand(ctx context.Context, path string, j Job, lockFile *os.File) *exec.Cmd {
	cmd := exec.CommandContext(ctx, path)
	if lockFile != nil && j.GuardHook != "" {
		// An orphaned hook must finish before a guard can change ingress.
		cmd.ExtraFiles = []*os.File{lockFile}
	}
	return cmd
}

func runHook(ctx context.Context, c Config, j Job, event, node string) error {
	return runLockedHook(ctx, c, j, event, node, nil)
}
func runLockedHook(ctx context.Context, c Config, j Job, event, node string, lockFile *os.File) error {
	_, err := exchangeHook(ctx, c, j, event, node, lockFile)
	return err
}

func observeHook(ctx context.Context, c Config, j Job, lockFile *os.File) (Feedback, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return exchangeHook(ctx, c, j, "observe", j.From.Node, lockFile)
}

func exchangeHook(ctx context.Context, c Config, j Job, event, node string, lockFile *os.File) (Feedback, error) {
	var empty Feedback
	if err := checkHook(c.Hook); err != nil {
		return empty, err
	}
	w := c.Workloads[j.Name]
	request := handoff{Version: version, ID: j.ID, Workload: j.Name, Event: event, Source: j.From.Node, Target: j.To.Node,
		Node: node, Address: c.Nodes[node].Address, Port: w.ingressPort()}
	switch event {
	case "observe":
		request.HealthPath = w.HealthPath
		if w.project != nil {
			for _, m := range w.project.members {
				if m.published != 0 {
					request.HealthPath = m.spec.HealthPath
				}
			}
		}
		if request.HealthPath == "" || node == "" || j.Policy == nil || !j.Policy.feedbackEnabled() {
			return empty, errors.New("missing feedback policy or health path")
		}
		request.MaxInFlight = j.Policy.MaxInFlight
	case "pace", "unpace":
		if j.Policy == nil || j.Policy.PaceDelayMS <= 0 || j.Policy.PaceLeaseMS <= 0 ||
			j.Policy.validatePolicy(event == "unpace") != nil || node != j.From.Node {
			return empty, errors.New("missing or invalid pacing policy")
		}
		if event == "pace" {
			request.DelayMS, request.LeaseMS = j.Policy.PaceDelayMS, j.Policy.PaceLeaseMS
		}
		if j.Policy.PaceMaxDelayMS > 0 {
			if j.Pacing == nil || j.Pacing.Round < 1 || j.Pacing.Round >= j.Policy.MaxRounds ||
				j.Pacing.DelayMS < 1 || j.Pacing.DelayMS > j.Policy.PaceMaxDelayMS {
				return empty, errors.New("invalid progressive lease")
			}
			request.Round = j.Pacing.Round
			if event == "pace" {
				request.DelayMS = j.Pacing.DelayMS
			}
		}
	}
	data, err := json.Marshal(request)
	if err != nil {
		return empty, err
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	cmd := hookCommand(ctx, c.Hook, j, lockFile)
	cmd.Stdin = bytes.NewReader(append(data, '\n'))
	cmd.Stderr = os.Stderr
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return empty, fmt.Errorf("%s hook: %w", event, err)
	}
	bad := fmt.Errorf("missing or invalid %s acknowledgement from hook", event)
	if len(out) > 4096 {
		return empty, bad
	}
	want := ack{version, j.ID, event, node, true}
	switch {
	case event == "observe":
		var response struct {
			ack
			Healthy   *bool  `json:"healthy"`
			LatencyMS *int64 `json:"latencyMs"`
			InFlight  *int   `json:"inFlight"`
		}
		if strict(out, &response) != nil || response.ack != want || response.Healthy == nil ||
			response.LatencyMS == nil || *response.LatencyMS < 0 || response.InFlight == nil || *response.InFlight < 0 {
			return empty, bad
		}
		return Feedback{Healthy: *response.Healthy, LatencyMS: *response.LatencyMS, InFlight: *response.InFlight}, nil
	case request.Round != 0:
		var response struct {
			ack
			Round   int   `json:"round"`
			DelayMS int64 `json:"delayMs"`
		}
		if strict(out, &response) != nil || response.ack != want || response.Round != request.Round || response.DelayMS != request.DelayMS {
			return empty, bad
		}
	default:
		var response ack
		if strict(out, &response) != nil || response != want {
			return empty, bad
		}
	}
	return empty, nil
}
func (c *controller) setup(ctx context.Context, path string) {
	c.observe = func(j Job) (Feedback, error) { return observeHook(ctx, c.cfg, j, c.lockFile) }
	c.armGuard = func(id string) error { return startGuard(path, id) }
	c.connect = func(j Job) (endpoints, error) { return dial(ctx, c.cfg, path, j) }
	c.hook = func(j Job, event, node string) error { return runLockedHook(ctx, c.cfg, j, event, node, c.lockFile) }
}
func (c *controller) attempt(ctx context.Context, path string, j Job, dry bool) error {
	c.setup(ctx, path)
	err := c.begin(j, dry)
	if err == nil || dry {
		return err
	}
	// A save can fail after rename. Re-read the decision rather than guessing
	// which side owns the service from an in-memory phase or a failed RPC.
	if reload := c.load(); reload != nil {
		return errors.Join(err, reload)
	}
	if c.state.Active == nil {
		return err
	}
	switch c.state.Active.Phase {
	case "preparing", "holding", "unholding", "stopping", "stopped", "restoring", "staged":
		recovery, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		c.setup(recovery, path)
		if rollback := c.recover(); rollback != nil {
			return fmt.Errorf("%w; automatic rollback blocked: %v; run recover", err, rollback)
		}
		return fmt.Errorf("%w; rolled back to %s", err, j.From.Node)
	default:
		if c.state.Active.GuardHook != "" {
			return fmt.Errorf("%w; recovery guard armed, check status", err)
		}
		return fmt.Errorf("%w; durable decision pending, run recover", err)
	}
}

const usage = `cmotion [--config PATH] [--profile NAME] [--target-delta-ms N] [--max-pause-ms N] [--disk-verification readback|stream] COMMAND
  --if-owner NODE/GENERATION   require the observed source for check or move
  --transaction-id ID          correlate a guarded move with a fresh 32-hex ID
  validate                  validate configuration without touching Docker
  status                    read durable controller state
  receipt ID                read one transaction receipt (null if absent)
  bootstrap WORKLOAD NODE   create a new managed service and activate it
  stop WORKLOAD [SIGNAL]    shut down for maintenance using the image default, SIGTERM or SIGINT
  update WORKLOAD NEW_JSON  adopt a revised workload on its stopped, unchanged private disk
  cancel-start ID           return a failed maintenance start to offline with its disk intact
  cold-start WORKLOAD       restart a stopped owner from its existing disk, losing RAM
  health WORKLOAD           inspect the recorded owner and check HTTP readiness
  route WORKLOAD            reapply ingress for a verified owner after a proxy restart
  check WORKLOAD NODE       check moving the current service to NODE
  compose FILE              render and validate a Compose file as a workloads map
  move WORKLOAD NODE        move the running service or project to NODE
  recover                   reconcile the unfinished transaction
  recover-cold ID           allow loss of RAM on the stopped owner of an interrupted job
  worker                    serve one trusted controller over standard I/O`

// Run handles one cMotion command and writes its result to out.
func Run(args []string, out io.Writer) error {
	f := flag.NewFlagSet("cmotion", flag.ContinueOnError)
	path := f.String("config", "/etc/c4-migrate/config.json", "configuration file")
	profile := f.String("profile", "", "cutover preset for move or check (ultra-low-latency, balanced, availability, maintenance)")
	delta := f.Int64("target-delta-ms", 0, "tighter transfer time target for this move")
	pause := f.Int64("max-pause-ms", 0, "tighter estimated pause limit for move or check")
	verification := f.String("disk-verification", "", "readback (default) or stream (skip post-write disk reread) for one move")
	var request moveRequest
	f.StringVar(&request.owner, "if-owner", "", "expected NODE/GENERATION for check or move")
	f.StringVar(&request.id, "transaction-id", "", "fresh 32-hex ID for a guarded move")
	f.Usage = func() { fmt.Fprintln(f.Output(), usage) }
	if err := f.Parse(args); err != nil {
		return err
	}
	var emptyGuard string
	f.Visit(func(opt *flag.Flag) {
		if (opt.Name == "if-owner" || opt.Name == "transaction-id") && opt.Value.String() == "" {
			emptyGuard = opt.Name
		}
	})
	if emptyGuard != "" {
		return fmt.Errorf("--%s cannot be empty", emptyGuard)
	}
	cmd := f.Arg(0)
	if err := request.validate(cmd); err != nil {
		return err
	}
	if *profile != "" && cmd != "move" && cmd != "check" {
		return errors.New("--profile applies only to move or check")
	}
	if *verification != "" && cmd != "move" {
		return errors.New("--disk-verification applies only to move")
	}
	switch cmd {
	case "guard":
		if f.NArg() != 2 || !safeID.MatchString(f.Arg(1)) {
			return errors.New("guard requires a transaction ID")
		}
	case "compose":
		if f.NArg() != 2 || *delta != 0 || *pause != 0 {
			return errors.New(usage)
		}
		return renderCompose(f.Arg(1), out)
	case "stop":
		if (f.NArg() != 2 && f.NArg() != 3) || !validStopSignal(f.Arg(2)) {
			return errors.New(usage)
		}
	case "cold-start", "recover-cold", "cancel-start", "health", "route", "receipt":
		if f.NArg() != 2 {
			return errors.New(usage)
		}
	case "bootstrap", "check", "move", "update":
		if f.NArg() != 3 {
			return errors.New(usage)
		}
	case "validate", "status", "recover", "worker":
		if f.NArg() != 1 {
			return errors.New(usage)
		}
	default:
		return errors.New(usage)
	}
	cfg, err := loadConfig(*path)
	if err != nil {
		return err
	}
	if *verification != "" {
		cfg.Migration.DiskVerification = *verification
		if err := cfg.Migration.validate(); err != nil {
			return err
		}
	}
	if *delta != 0 && cmd != "move" {
		return errors.New("--target-delta-ms applies only to move")
	}
	if *pause != 0 && cmd != "move" && cmd != "check" {
		return errors.New("--max-pause-ms applies only to move or check")
	}
	if *profile != "" || *delta != 0 || *pause != 0 {
		cfg.Migration, err = cfg.Migration.forMove(*profile, *delta, *pause)
		if err != nil {
			return request.failure(out, err)
		}
	}
	if cmd == "validate" {
		return json.NewEncoder(out).Encode(map[string]any{"valid": true, "version": version, "workerProtocol": workerProtocol})
	}
	if os.Geteuid() != 0 {
		return errors.New("requires root on the managed Linux host")
	}
	syscall.Umask(0077)
	if cmd == "worker" {
		return serve(cfg, base, os.Stdin, out)
	}
	if cfg.Node != cfg.Controller {
		return errors.New("run on the configured controller")
	}
	c := &controller{cfg: cfg, dir: filepath.Join(base, "controller"), log: os.Stderr}
	if cmd != "status" && cmd != "receipt" {
		flags := syscall.LOCK_EX | syscall.LOCK_NB
		if cmd == "guard" {
			if !cfg.Migration.AutoRecover {
				return errors.New("controller recovery guard is disabled")
			}
			if err := guardReady(); err != nil {
				return err
			}
			flags = syscall.LOCK_EX
		}
		file, err := acquire(c.dir, flags)
		if err != nil {
			return err
		}
		defer file.Close()
		c.lockFile = file
	}
	if cmd == "guard" {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		c.setup(ctx, *path)
		return c.guardedRecovery(ctx, f.Arg(1))
	}
	if err = c.load(); err != nil {
		return err
	}
	if cmd == "status" {
		return json.NewEncoder(out).Encode(c.state)
	}
	if cmd == "receipt" {
		job, err := c.receipt(f.Arg(1))
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(job)
	}
	if cmd != "health" && cmd != "recover" {
		if err := checkHook(cfg.Hook); err != nil {
			return err
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	if cmd == "health" || cmd == "route" {
		if c.state.Stopped[f.Arg(1)] {
			return errors.New("owner stopped for maintenance")
		}
		c.setup(ctx, *path)
		j, err := c.coldPlan(f.Arg(1))
		if err != nil {
			return err
		}
		e, err := c.connect(j)
		if err != nil {
			return err
		}
		defer e.close()
		if _, err = e.call(j.To.Node, Request{Op: "health"}); err != nil {
			return err
		}
		if cmd == "route" {
			if err = c.hook(j, "activate", j.To.Node); err != nil {
				return err
			}
		}
		return json.NewEncoder(out).Encode(map[string]any{"healthy": true, "owner": j.To.Node, "workload": j.Name, "routed": cmd == "route"})
	}
	if cmd == "update" {
		next, err := loadConfig(f.Arg(2))
		if err != nil {
			return err
		}
		c.setup(ctx, *path)
		if err = c.update(f.Arg(1), next); err != nil {
			return err
		}
	} else if cmd == "cancel-start" {
		c.setup(ctx, *path)
		if err = c.cancelStart(f.Arg(1)); err != nil {
			return err
		}
	} else if cmd == "recover-cold" {
		c.setup(ctx, *path)
		if err = c.recoverCold(f.Arg(1)); err != nil {
			return err
		}
	} else if cmd == "recover" {
		c.setup(ctx, *path)
		if err = c.recover(); err != nil {
			return err
		}
	} else {
		var j Job
		if cmd == "cold-start" || cmd == "stop" {
			j, err = c.coldPlan(f.Arg(1))
			if cmd == "stop" {
				if c.state.Stopped[j.Name] {
					return errors.New("owner already stopped")
				}
				j.Stop, j.Cold = true, false
				j.StopSignal = f.Arg(2)
			}
		} else {
			j, err = c.plan(f.Arg(1), f.Arg(2), cmd == "bootstrap")
		}
		if err != nil {
			return err
		}
		if request.owner != "" {
			if err = c.bindRequest(&j, request); err != nil {
				return err
			}
		}
		if err = c.attempt(ctx, *path, j, cmd == "check"); err != nil {
			return request.failure(out, err)
		}
		if cmd == "check" {
			return json.NewEncoder(out).Encode(map[string]any{"ready": true, "source": j.From.Node, "target": j.To.Node, "workload": j.Name})
		}
	}
	return json.NewEncoder(out).Encode(c.state)
}
