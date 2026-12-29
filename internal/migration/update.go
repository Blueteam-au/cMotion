package migration

import (
	"errors"
	"maps"
)

// Only the definition of an explicitly stopped, disk-backed service can
// change. The controller keeps the old configuration until state.json is
// replaced. With either definition a cold start can recreate absent containers.
func (c *controller) update(name string, next Config) error {
	j, err := c.coldPlan(name)
	if err != nil {
		return err
	}
	if !c.state.Stopped[name] {
		return errors.New("stop the owner for maintenance before updating")
	}
	if err = next.validate(); err != nil {
		return err
	}
	old, replacement := c.cfg.Workloads[name], next.Workloads[name]
	if next.Node != c.cfg.Node || next.Controller != c.cfg.Controller ||
		!maps.Equal(next.Nodes, c.cfg.Nodes) || next.Hook != c.cfg.Hook ||
		replacement.Port != old.Port || replacement.Volume == nil || old.Volume == nil ||
		*replacement.Volume != *old.Volume {
		return errors.New("update requires the same peers, handoff, port and private volume")
	}
	fp := next.fingerprint(name)
	if fp == j.To.Fingerprint {
		return errors.New("unchanged workload definition")
	}
	for other, owner := range c.state.Owners {
		if other != name && next.fingerprint(other) != owner.Fingerprint {
			return errors.New("update only one managed workload at a time")
		}
	}
	e, err := c.connect(j)
	if err != nil {
		return err
	}
	defer e.close()
	if _, err = e.call(j.To.Node, Request{Op: "prepare-update"}); err != nil {
		return err
	}
	// No writer is running or started here. The only durable decision is
	// the atomic owner fingerprint change. The stopped marker stays set.
	j.Cold = false
	j.From = j.To
	j.To.Fingerprint = fp
	c.state.Owners[name] = j.To
	c.state.Active = &j
	return c.finish("updated")
}

func (n *node) prepareUpdate() error {
	if n.w.Volume == nil {
		return errors.New("update requires a private disk")
	}
	app, err := n.checkStopped()
	if err != nil {
		return err
	}
	net, err := n.find("net")
	if err != nil {
		return err
	}
	if (app != nil && !app.stopped()) || (net != nil && !net.stopped()) {
		return errors.New("both managed containers must be stopped")
	}
	if mounted, err := n.mounted(); err != nil || mounted {
		return errors.New("owner volume must be unmounted")
	}
	if mapped, err := n.mapped(); err != nil || mapped {
		return errors.New("owner disk still mapped or unverified")
	}
	if loops, err := runLoopUsers(n.image()); err != nil || loops != "" {
		return errors.New("owner disk still attached or unverified")
	}
	// Only remove the verified old stopped containers. A retry is safe
	// after either removal. Never force removal or touch the data image.
	for _, i := range []*instance{app, net} {
		if i != nil {
			if err := removeContainer(engine, i.ID, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// Failed replacement images can exit before the first readiness probe.
// Never cancel a bootstrap, move, crash recovery or possible activation.
func (c *controller) cancelStart(id string) error {
	j := c.state.Active
	if j == nil || j.ID != id || j.Phase != "starting" || !j.Cold || !c.state.Stopped[j.Name] ||
		j.To != c.state.Owners[j.Name] || j.To.Fingerprint != c.cfg.fingerprint(j.Name) ||
		c.cfg.Workloads[j.Name].Volume == nil {
		return errors.New("expected the current uncommitted maintenance start ID and original configuration")
	}
	e, err := c.connect(*j)
	if err != nil {
		return err
	}
	defer e.close()
	if _, err = e.call(j.To.Node, Request{Op: "check-restart"}); err != nil {
		return err
	}
	if err = c.checkpoint("cancelling-start"); err != nil {
		return err
	}
	return c.cancelOfflineStart(e)
}

func (c *controller) cancelOfflineStart(e endpoints) error {
	j := c.state.Active
	if err := c.hook(*j, "hold", j.To.Node); err != nil {
		return err
	}
	if _, err := e.call(j.To.Node, Request{Op: "cancel-start"}); err != nil {
		return err
	}
	return c.finish("offline")
}

func (n *node) cancelStart() error {
	if n.w.Volume == nil {
		return errors.New("cancel-start requires a private disk")
	}
	if _, err := n.checkStopped(); err != nil {
		return err
	}
	if err := n.removeContainers(false); err != nil {
		return err
	}
	if err := n.unmount(); err != nil {
		return err
	}
	if err := n.unmapDisk(); err != nil {
		return err
	}
	return n.release()
}
