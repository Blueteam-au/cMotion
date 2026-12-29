package migration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"
)

// One local, transient waiter per opted-in live move. The normal controller
// holds the exclusive lock before this service is started. There is no clock
// or heartbeat based takeover, and a paused controller retains the lock.
func startGuard(path, id string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	config, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	args := []string{"--quiet", "--collect", "--service-type=notify", "--unit=c4-migrate-guard-" + id,
		"--property=TimeoutStartSec=7s", "--property=UMask=0077", "--property=LimitCORE=0"}
	// Re-enter the same wrapped binary with its Nix runtime dependencies.
	for _, name := range []string{"PATH", "C4_MIGRATE_TRACKING", "C4_MIGRATE_LOCAL_PAGING"} {
		if value, ok := os.LookupEnv(name); ok {
			args = append(args, "--setenv="+name+"="+value)
		}
	}
	_, err = run(8*time.Second, "systemd-run", append(args, exe, "--config", config, "guard", id)...)
	return err
}

// systemd-run waits for this acknowledgement. A missing configuration
// or unavailable notifier must fail admission before worker reservation.
func guardReady() error {
	socket := os.Getenv("NOTIFY_SOCKET")
	if socket == "" {
		return errors.New("missing systemd guard notification socket")
	}
	conn, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: socket, Net: "unixgram"})
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.Write([]byte("READY=1"))
	return err
}

var errWorkerBusy = errors.New("previous worker session still open")

// A disconnected worker may still be finishing a checkpoint. Retry only a
// failed handshake, never an operation with an uncertain acknowledgement.
func waitForWorkers(ctx context.Context, open func(Job) (endpoints, error)) func(Job) (endpoints, error) {
	return func(j Job) (endpoints, error) {
		for delay := 25 * time.Millisecond; ; delay = min(250*time.Millisecond, delay*2) {
			e, err := open(j)
			if !errors.Is(err, errWorkerBusy) {
				return e, err
			}
			select {
			case <-ctx.Done():
				return nil, errors.Join(ctx.Err(), err)
			case <-time.After(delay):
			}
		}
	}
}

// Called only while holding the controller lock. Reload after waiting,
// even when the starter reported a failed save. Never follow a later job.
func (c *controller) guardedRecovery(ctx context.Context, id string) error {
	if err := c.load(); err != nil {
		return err
	}
	j := c.state.Active
	if j == nil || j.ID != id {
		return nil
	}
	if !c.cfg.Migration.AutoRecover || j.Policy == nil || !j.Policy.AutoRecover || j.From.Node == "" ||
		j.Cold || j.ColdRecovery || j.Stop || j.GuardHook != c.cfg.Hook {
		return errors.New("guard requires the original opted-in live move and hook")
	}
	j.GuardPhase = j.Phase
	start := time.Now()
	open := c.connect
	c.connect = waitForWorkers(ctx, func(job Job) (endpoints, error) {
		e, err := open(job)
		j.Timings["guardConnect"] = ms(time.Since(start))
		return e, err
	})
	defer func() { c.connect = open }()
	if err := c.recover(); err != nil {
		return fmt.Errorf("guard recovery blocked for %s: %w", id, err)
	}
	return nil
}
