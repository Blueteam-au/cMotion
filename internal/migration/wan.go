package migration

import (
	"errors"
	"fmt"
	"time"
)

// A single worker processes frames in order and exits on the first error.
// Only the tiny receive acknowledgements (at most four) are outstanding.
// The controller never queues restore until the source has finished both
// sends, confirmed fencing and the restoring journal entry is durable.
type wanBatch struct {
	job     *Job
	pending []Request
}

func (b *wanBatch) sent(dst *client, r Request) error {
	b.pending = append(b.pending, r)
	if r.Layer == "memory" && !r.Final {
		// Charge the entire remaining round trip to live memory. No next
		// round or admission decision can race receiver verification.
		return b.verify(dst)
	}
	return nil
}

func (b *wanBatch) verify(dst *client) error {
	for _, r := range b.pending {
		if _, err := dst.response(); err != nil {
			return fmt.Errorf("receive %s: %w", r.Layer, err)
		}
		rep, err := dst.response()
		if err != nil {
			return fmt.Errorf("verify %s: %w", r.Layer, err)
		}
		if r.Layer == "disk" {
			key := fmt.Sprintf("readback-disk-%d", r.Round)
			if r.Final {
				key = "readback-disk-final"
			}
			b.job.Bytes[key], b.job.Timings[key] = rep.ReadbackBytes, rep.ReadbackMS
		}
	}
	b.pending = b.pending[:0]
	return nil
}

func (e *cluster) restoreAndProbe() (Reply, error) {
	dst, b := e.clients[e.target], e.pipeline
	start := time.Now()
	for _, op := range []string{"restore", "probe"} {
		if err := writeLine(dst.out, Request{Op: op}); err != nil {
			return Reply{}, err
		}
	}
	if err := b.verify(dst); err != nil {
		return Reply{}, err
	}
	// Account for the deferred network tail once in transfer-final so
	// historical overhead doesn't count it again as restore time.
	tail := ms(time.Since(start))
	b.job.Timings["receiverTail"] = tail
	b.job.Timings["transfer-final"] += tail
	err := b.job.measure("restore", func() error {
		_, err := dst.response()
		return err
	})
	if err != nil {
		return Reply{}, fmt.Errorf("restore: %w", err)
	}
	return dst.response()
}

// Only the controller that just probed the live source and has never
// issued stop may take this shortcut. A recovered "stopping" journal is
// ambiguous and must still fence the receiver before source recovery.
func (c *controller) rejectFreeze(e endpoints, phase string, reason error) error {
	if !c.state.Active.Policy.WANPipeline {
		return errors.Join(reason, c.checkpoint(phase))
	}
	if err := c.checkpoint("unholding"); err != nil {
		return errors.Join(reason, err)
	}
	return errors.Join(reason, c.unholdSource(e))
}

func (c *controller) unholdSource(e endpoints) error {
	j := c.state.Active
	if err := c.hook(*j, "activate", j.From.Node); err != nil {
		return err
	}
	j.finishDowntime()
	if err := c.checkpoint("unholding"); err != nil {
		return err
	}
	if _, err := e.call(j.To.Node, Request{Op: "discard"}); err != nil {
		return err
	}
	if _, err := e.call(j.From.Node, Request{Op: "release"}); err != nil {
		return err
	}
	return c.finish("rolled-back")
}
