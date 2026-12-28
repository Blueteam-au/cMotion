package main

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
	ID      string           `json:"id"`
	Name    string           `json:"workload"`
	From    Owner            `json:"from"`
	To      Owner            `json:"to"`
	Phase   string           `json:"phase"`
	Started time.Time        `json:"started"`
	Ended   *time.Time       `json:"ended,omitempty"`
	Before  string           `json:"healthDigest,omitempty"`
	Timings map[string]int64 `json:"durationMs"`
	Bytes   map[string]int64 `json:"bytes"`
}
type State struct {
	Version int              `json:"version"`
	Owners  map[string]Owner `json:"owners"`
	Active  *Job             `json:"active,omitempty"`
	Last    *Job             `json:"last,omitempty"`
}
type Request struct {
	Op    string `json:"op"`
	Round int    `json:"round,omitempty"`
	Layer string `json:"layer,omitempty"`
	Final bool   `json:"final,omitempty"`
}
type Reply struct {
	Error         string `json:"error,omitempty"`
	Identity      string `json:"identity,omitempty"`
	Compatibility string `json:"compatibility,omitempty"`
	Digest        string `json:"digest,omitempty"`
}
type endpoints interface {
	call(node string, r Request) (Reply, error)
	copy(r Request) (int64, error)
	close()
}
type controller struct {
	cfg     Config
	dir     string
	state   State
	connect func(Job) (endpoints, error)
	hook    func(Job, string, string) error
	log     io.Writer
}

func (c *controller) load() error {
	c.state = State{}
	err := read(filepath.Join(c.dir, "state.json"), &c.state)
	if errors.Is(err, os.ErrNotExist) {
		c.state = State{Version: version, Owners: map[string]Owner{}}
		return nil
	}
	if err != nil {
		return err
	}
	if c.state.Version != version || c.state.Owners == nil {
		return errors.New("incompatible or invalid journal")
	}
	return nil
}
func (c *controller) checkpoint(phase string) error {
	j := c.state.Active
	j.Phase = phase
	if err := save(filepath.Join(c.dir, "state.json"), c.state); err != nil {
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
	return save(filepath.Join(c.dir, "state.json"), c.state)
}
func (j *Job) measure(label string, fn func() error) error {
	t := time.Now()
	err := fn()
	j.Timings[label] = time.Since(t).Milliseconds()
	return err
}
func (j *Job) transfer(e endpoints, layer string, round int, final bool) error {
	name := layer + "-final"
	if !final {
		name = fmt.Sprintf("%s-%d", layer, round)
	}
	return j.measure("transfer-"+name, func() error {
		n, err := e.copy(Request{Layer: layer, Round: round, Final: final})
		j.Bytes[name] = n
		return err
	})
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

func (c *controller) begin(j Job, dry bool) error {
	e, err := c.connect(j)
	if err != nil {
		return err
	}
	defer e.close()
	dst, err := e.call(j.To.Node, Request{Op: "check"})
	if err != nil {
		return err
	}
	if j.From.Node != "" {
		src, err := e.call(j.From.Node, Request{Op: "check"})
		if err != nil {
			return err
		}
		if src.Compatibility == "" || src.Compatibility != dst.Compatibility {
			return errors.New("host, CPU, image or runtime mismatch")
		}
	}
	if dry {
		return nil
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

func (c *controller) start(e endpoints) error {
	j := c.state.Active
	if _, err := e.call(j.To.Node, Request{Op: "bootstrap"}); err != nil {
		return err
	}
	if _, err := e.call(j.To.Node, Request{Op: "probe"}); err != nil {
		return err
	}
	return c.commit(e)
}

func (c *controller) move(e endpoints) error {
	j := c.state.Active
	src, dst := j.From.Node, j.To.Node
	w := c.cfg.Workloads[j.Name]
	if _, err := e.call(src, Request{Op: "reserve"}); err != nil {
		return err
	}
	if _, err := e.call(dst, Request{Op: "prepare"}); err != nil {
		return err
	}
	if w.Volume != nil {
		if err := j.transfer(e, "disk", 0, false); err != nil {
			return err
		}
	}
	for i := 0; i < w.passes(); i++ {
		err := j.measure(fmt.Sprintf("predump-%d", i), func() error {
			_, err := e.call(src, Request{Op: "predump", Round: i})
			return err
		})
		if err != nil {
			return err
		}
		if err = j.transfer(e, "memory", i, false); err != nil {
			return err
		}
	}
	if err := c.checkpoint("holding"); err != nil {
		return err
	}
	hold := time.Now()
	if err := j.measure("drain", func() error { return c.hook(*j, "hold", src) }); err != nil {
		return err
	}
	probe, err := e.call(src, Request{Op: "probe"})
	if err != nil {
		return err
	}
	j.Before = probe.Digest
	if err = c.checkpoint("stopping"); err != nil {
		return err
	}
	if err = j.measure("stop", func() error {
		_, err := e.call(src, Request{Op: "stop"})
		return err
	}); err != nil {
		return err
	}
	if err = c.checkpoint("stopped"); err != nil {
		return err
	}
	if w.Volume != nil {
		if err = j.transfer(e, "disk", 0, true); err != nil {
			return err
		}
	}
	if err = j.transfer(e, "memory", w.passes(), true); err != nil {
		return err
	}
	if _, err = e.call(src, Request{Op: "fenced"}); err != nil {
		return err
	}
	if err = c.checkpoint("restoring"); err != nil {
		return err
	}
	if err = j.measure("restore", func() error {
		_, err := e.call(dst, Request{Op: "restore"})
		return err
	}); err != nil {
		return err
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
	if c.cfg.Workloads[j.Name].MatchBody && j.Before != "" && probe.Digest != j.Before {
		return errors.New("health fingerprint changed")
	}
	return nil
}

// Once the commit decision is durable, delivery of activate can be ambiguous.
// Recovery can only finish activation on the selected node, never roll back.
func (c *controller) commit(e endpoints) error {
	j := c.state.Active
	c.state.Owners[j.Name] = j.To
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
	if j.To.Fingerprint != c.cfg.fingerprint(j.Name) {
		return errors.New("restore original configuration before recovery")
	}
	e, err := c.connect(*j)
	if err != nil {
		return err
	}
	defer e.close()
	switch j.Phase {
	case "starting":
		return c.start(e)
	case "committing":
		// Activation might already have accepted writes. Only check liveness.
		if _, err := e.call(j.To.Node, Request{Op: "probe"}); err != nil {
			return err
		}
		return c.activate(e)
	case "cleaning":
		return c.cleanup(e)
	case "preparing", "holding", "stopping", "stopped", "restoring", "reverting":
		if _, err = e.call(j.To.Node, Request{Op: "discard"}); err != nil {
			return err
		}
		if _, err = e.call(j.From.Node, Request{Op: "resume"}); err != nil {
			return err
		}
		if j.Phase != "preparing" {
			if j.Phase != "reverting" {
				if err = c.healthy(e, j.From.Node); err != nil {
					return err
				}
				if err = c.checkpoint("reverting"); err != nil {
					return err
				}
			}
			if err = c.hook(*j, "activate", j.From.Node); err != nil {
				return err
			}
		}
		if _, err = e.call(j.From.Node, Request{Op: "release"}); err != nil {
			return err
		}
		return c.finish("rolled-back")
	default:
		return fmt.Errorf("unknown journal phase %q", j.Phase)
	}
}
