package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"time"
)

// The protocol limits CRIU parent depth independently of controller policy.
const maxLiveRounds = 16
const maxBaselineRate = 65536

// Policy changes do not change service identity. The active job records the
// exact thresholds used for admission, including the resolved defaults.
type Policy struct {
	DiskVerification  string `json:"diskVerification,omitempty"`
	BaselineDiskMiBPS int64  `json:"baselineDiskMiBps,omitempty"`
	StageStopped      bool   `json:"stageStopped,omitempty"`
	TargetDeltaMS     int64  `json:"targetDeltaMs,omitempty"`
	MaxPauseMS        int64  `json:"maxPauseMs,omitempty"`
	OverheadMS        int64  `json:"overheadMs,omitempty"`
	MaxRounds         int    `json:"maxRounds,omitempty"`
	MaxSeconds        int    `json:"maxSeconds,omitempty"`
}

func (p Policy) defaults() Policy {
	if p.DiskVerification == "" {
		p.DiskVerification = "readback"
	}
	if p.TargetDeltaMS == 0 {
		p.TargetDeltaMS = 50
	}
	if p.MaxPauseMS == 0 {
		p.MaxPauseMS = 4000
	}
	if p.OverheadMS == 0 {
		p.OverheadMS = 1700
	}
	if p.MaxRounds == 0 {
		p.MaxRounds = 8
	}
	if p.MaxSeconds == 0 {
		p.MaxSeconds = 120
	}
	return p
}
func (p Policy) validate() error {
	p = p.defaults()
	if p.DiskVerification != "readback" && p.DiskVerification != "stream" {
		return errors.New("diskVerification must be readback or stream")
	}
	if p.BaselineDiskMiBPS < 0 || p.BaselineDiskMiBPS > maxBaselineRate {
		return errors.New("baselineDiskMiBps must be zero (unlimited) or 1..65536")
	}
	if p.TargetDeltaMS < 1 || p.OverheadMS < 1 || p.MaxPauseMS <= p.OverheadMS || p.MaxPauseMS > 60000 || p.TargetDeltaMS >= p.MaxPauseMS ||
		p.MaxRounds < 2 || p.MaxRounds > maxLiveRounds || p.MaxSeconds < 1 || p.MaxSeconds > 1200 {
		return errors.New("invalid migration policy: require positive timing budgets, overhead and target below maxPauseMs, 2..16 rounds and 1..1200 seconds")
	}
	return nil
}

type Sample struct {
	ServiceFloorMS   int64  `json:"serviceFloorMs,omitempty"`
	Round            int    `json:"round"`
	MemoryBytes      int64  `json:"memoryBytes"`
	DiskBytes        int64  `json:"diskBytes"`
	PayloadMS        int64  `json:"payloadMs"`
	DeltaMS          int64  `json:"deltaMs"`
	TransferMS       int64  `json:"transferMs"`
	EstimatedPauseMS int64  `json:"estimatedPauseMs"`
	Decision         string `json:"decision"`
}

func ms(d time.Duration) int64 { return int64((d + time.Millisecond - 1) / time.Millisecond) }

// A fast member must not hide a slow one when small frames fit in SSH
// buffers. Compare each stream with its own baseline. Disk payload time
// excludes scans and rereads, which the full transfer budget covers.
func (j *Job) serviceFloor(layer string, latest map[string]memberStats) int64 {
	var floor int64
	for name, s := range latest {
		base := j.Members[layer+"-0"][name]
		if base.Bytes <= 0 {
			continue
		}
		elapsed := base.PayloadMS
		if layer == "memory" {
			elapsed = base.ElapsedMS
		}
		floor = max(floor, int64(math.Ceil(float64(s.Bytes)*float64(elapsed)/float64(base.Bytes))))
	}
	return floor
}

// Time the whole memory transfer and the actual relay of changed disk blocks.
// Include hash scans, fsync and disk re-verification in the full pause budget.
// For small bursts, SSH buffering can make payload time look deceptively low.
// Impose a floor based on the measured throughput of the initial memory copy.
func (p Policy) sample(history []Sample, memory, disk stats, elapsed time.Duration) Sample {
	s := Sample{Round: len(history), MemoryBytes: memory.Bytes, DiskBytes: disk.Bytes,
		PayloadMS: ms(memory.Elapsed + disk.Payload), TransferMS: ms(memory.Elapsed + disk.Elapsed)}
	s.ServiceFloorMS = memory.floorMS + disk.floorMS
	s.DeltaMS = max(s.PayloadMS, s.ServiceFloorMS)
	if len(history) > 0 {
		base := history[0]
		total := base.MemoryBytes + base.DiskBytes
		if total > 0 {
			extrapolated := int64(math.Ceil(float64(s.MemoryBytes+s.DiskBytes) * float64(base.PayloadMS) / float64(total)))
			s.DeltaMS = max(s.DeltaMS, extrapolated)
		}
	}
	// Include a margin for transport variance. Neither this estimate nor
	// an admission decision guarantees the post-checkpoint latency.
	s.EstimatedPauseMS = p.OverheadMS + (5*max(s.TransferMS, s.DeltaMS)+3)/4
	switch {
	case elapsed >= time.Duration(p.MaxSeconds)*time.Second:
		s.Decision = "timeout"
	case s.Round == 0:
		s.Decision = "baseline"
	case s.DeltaMS <= p.TargetDeltaMS && s.EstimatedPauseMS <= p.MaxPauseMS:
		s.Decision = "cutover"
	case s.Round+1 >= p.MaxRounds:
		s.Decision = "round-limit"
	case p.stalled(history, s):
		s.Decision = "stalled"
	default:
		s.Decision = "continue"
	}
	return s
}

// Do not keep an active service in pre-copy indefinitely. Allow jitter and
// slow convergence. Stop after three rounds without a meaningful improvement
// in the tighter constraint. The initial full copy is not a delta sample.
func (p Policy) stalled(history []Sample, latest Sample) bool {
	if len(history) < 4 {
		return false
	}
	pressure := func(s Sample) float64 {
		return max(float64(s.DeltaMS)/float64(p.TargetDeltaMS),
			float64(s.EstimatedPauseMS-p.OverheadMS)/float64(p.MaxPauseMS-p.OverheadMS))
	}
	prior := pressure(history[len(history)-3])
	for _, s := range history[len(history)-2:] {
		if pressure(s) < 0.95*prior {
			return false
		}
	}
	return pressure(latest) >= 0.95*prior
}

func (c *controller) preCopy(e endpoints) error {
	j := c.state.Active
	p := j.Policy
	if p == nil {
		return errors.New("missing migration policy")
	}
	start := time.Now()
	for i := 0; i < p.MaxRounds; i++ {
		var disk stats
		var err error
		if c.cfg.Workloads[j.Name].hasDisks() {
			disk, err = j.transfer(e, "disk", i, false)
			if err != nil {
				return err
			}
		}
		if err = j.measure(fmt.Sprintf("predump-%d", i), func() error {
			_, err := e.call(j.From.Node, Request{Op: "predump", Round: i})
			return err
		}); err != nil {
			return err
		}
		memory, err := j.transfer(e, "memory", i, false)
		if err != nil {
			return err
		}
		sample := p.sample(j.Rounds, memory, disk, time.Since(start))
		j.Rounds = append(j.Rounds, sample)
		if err = save(filepath.Join(c.dir, "state.json"), c.state); err != nil {
			return err
		}
		if c.log != nil {
			_ = json.NewEncoder(c.log).Encode(map[string]any{"time": time.Now().UTC(), "workload": j.Name, "id": j.ID, "phase": "preparing", "sample": sample})
		}
		switch sample.Decision {
		case "cutover":
			return nil
		case "baseline", "continue":
		default:
			return fmt.Errorf("pre-copy did not converge (%s): delta %d ms, estimated pause %d ms, ingress still open", sample.Decision, sample.DeltaMS, sample.EstimatedPauseMS)
		}
	}
	return errors.New("pre-copy exhausted")
}
