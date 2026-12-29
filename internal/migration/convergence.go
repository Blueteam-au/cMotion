package migration

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"time"
)

// The protocol limits CRIU parent depth independently of controller policy.
const maxLiveRounds = 16
const maxBaselineRate = 65536

// Policy changes do not change service identity. The active job records the
// exact thresholds used for admission, including the resolved defaults.
type Policy struct {
	WANPipeline         bool           `json:"wanPipeline,omitempty"`
	CompressFinalMemory bool           `json:"compressFinalMemory,omitempty"`
	PaceMaxDelayMS      int64          `json:"paceMaxDelayMs,omitempty"`
	MaxInFlight         int            `json:"maxInFlight,omitempty"`
	MaxLatencyMS        int64          `json:"maxLatencyMs,omitempty"`
	Profile             string         `json:"profile,omitempty"`
	PreferredPauseMS    int64          `json:"preferredPauseMs,omitempty"`
	DrainMS             int64          `json:"drainMs,omitempty"`
	AutoRecover         bool           `json:"autoRecover,omitempty"`
	ForecastLeadMS      int64          `json:"forecastLeadMs,omitempty"`
	PaceDelayMS         int64          `json:"paceDelayMs,omitempty"`
	PaceLeaseMS         int64          `json:"paceLeaseMs,omitempty"`
	HugePageMiB         map[string]int `json:"hugePageMiB,omitempty"`
	DiskVerification    string         `json:"diskVerification,omitempty"`
	BaselineDiskMiBPS   int64          `json:"baselineDiskMiBps,omitempty"`
	StageStopped        bool           `json:"stageStopped,omitempty"`
	TargetDeltaMS       int64          `json:"targetDeltaMs,omitempty"`
	MaxPauseMS          int64          `json:"maxPauseMs,omitempty"`
	OverheadMS          int64          `json:"overheadMs,omitempty"`
	MaxRounds           int            `json:"maxRounds,omitempty"`
	MaxSeconds          int            `json:"maxSeconds,omitempty"`
}

func (p Policy) forWorkload(name string) Policy {
	p = p.defaults()
	p.HugePageMiB = maps.Clone(p.HugePageMiB)
	maps.DeleteFunc(p.HugePageMiB, func(key string, _ int) bool {
		return key != name && !strings.HasPrefix(key, name+".")
	})
	return p
}

func (p Policy) defaults() Policy {
	if p.PaceDelayMS > 0 && p.PaceLeaseMS == 0 {
		p.PaceLeaseMS = 5000
	}
	if p.feedbackEnabled() {
		if p.MaxInFlight == 0 {
			p.MaxInFlight = 32
		}
		if p.MaxLatencyMS == 0 {
			p.MaxLatencyMS = 350
		}
	}
	if p.DiskVerification == "" {
		p.DiskVerification = "readback"
	}
	p = p.budgetDefaults()
	if p.MaxRounds == 0 {
		p.MaxRounds = 8
		if p.PaceMaxDelayMS > 0 {
			p.MaxRounds = maxLiveRounds
		}
	}
	if p.MaxSeconds == 0 {
		p.MaxSeconds = 120
		if p.PaceMaxDelayMS > 0 {
			p.MaxSeconds = 300
		}
	}
	return p
}
func (p Policy) validate() error { return p.validatePolicy(false) }

func (p Policy) validatePolicy(recovery bool) error {
	// Older active journals carry the old multi-second limits. Recovery
	// never starts a new freeze, and must still be able to reconcile them.
	legacy := recovery && p.Profile == "" && p.DrainMS == 0 && p.PreferredPauseMS == 0
	p = p.defaults()
	if !legacy {
		if err := p.validateBudget(); err != nil {
			return err
		}
	}
	if p.WANPipeline && p.StageStopped {
		return errors.New("wanPipeline requires ordinary single-container restore")
	}
	if p.ForecastLeadMS < 0 || p.ForecastLeadMS > 60000 {
		return errors.New("forecastLeadMs must be zero (observe only) or 1..60000")
	}
	if err := p.validatePacing(); err != nil {
		return err
	}
	for key, size := range p.HugePageMiB {
		name, service, project := strings.Cut(key, ".")
		if !safeName.MatchString(name) || project && !safeName.MatchString(service) || size < 2 || size > 131072 || size%2 != 0 {
			return errors.New("hugePageMiB requires a workload or project.service and an even region size of 2..131072 MiB")
		}
	}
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
	ReadyHooksMS     int64     `json:"readyHooksMs,omitempty"`
	Feedback         *Feedback `json:"feedback,omitempty"`
	PaceDelayMS      int64     `json:"paceDelayMs,omitempty"`
	PaceElapsedMS    int64     `json:"paceElapsedMs,omitempty"`
	NextDelayMS      int64     `json:"nextDelayMs,omitempty"`
	Forecast         *Forecast `json:"forecast,omitempty"`
	PaceNext         bool      `json:"paceNext,omitempty"`
	ServiceFloorMS   int64     `json:"serviceFloorMs,omitempty"`
	Round            int       `json:"round"`
	MemoryBytes      int64     `json:"memoryBytes"`
	DiskBytes        int64     `json:"diskBytes"`
	PayloadMS        int64     `json:"payloadMs"`
	DeltaMS          int64     `json:"deltaMs"`
	TransferMS       int64     `json:"transferMs"`
	EstimatedPauseMS int64     `json:"estimatedPauseMs"`
	Decision         string    `json:"decision"`
}

func ms(d time.Duration) int64 { return int64((d + time.Millisecond - 1) / time.Millisecond) }

// The baseline floor replaces only the payload estimate. A slow service
// and non-payload work (scans, sync and rereads) can cost time together.
func (s Sample) transferBudget(delta int64) int64 {
	return delta + max(0, s.TransferMS-s.PayloadMS)
}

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
	s.EstimatedPauseMS = p.pause(s.transferBudget(s.DeltaMS))
	s.Decision = p.decision(history, s, elapsed)
	return s
}

func (p Policy) decision(history []Sample, s Sample, elapsed time.Duration) string {
	delta, pause := p.estimates(s, s.Forecast)
	switch {
	case elapsed >= time.Duration(p.MaxSeconds)*time.Second:
		return "timeout"
	case s.Round == 0:
		return "baseline"
	case delta <= p.TargetDeltaMS && pause <= p.MaxPauseMS:
		if p.preferAnother(history, s, delta, pause) {
			return "continue"
		}
		return "cutover"
	case s.Round+1 >= p.MaxRounds:
		return "round-limit"
	case p.stalled(history, s):
		return "stalled"
	default:
		return "continue"
	}
}

// Do not keep an active service in pre-copy indefinitely. Allow jitter and
// slow convergence. Stop after three rounds without a meaningful improvement
// in the tighter constraint. The initial full copy is not a delta sample.
func (p Policy) stalled(history []Sample, latest Sample) bool {
	// The paced pass copies changes made before its lease. Evaluate
	// progress on the next sample. Hard limits are checked first.
	if len(history) < 4 {
		return false
	}
	if history[len(history)-1].PaceNext {
		// Avoid the one-round observation lag. A sustained plateau at
		// the configured ceiling must still fail before the hard limit.
		if p.PaceMaxDelayMS == 0 {
			return false
		}
		for _, s := range history[len(history)-3:] {
			if s.PaceDelayMS != p.PaceMaxDelayMS {
				return false
			}
		}
	}
	pressure := func(s Sample) float64 {
		delta, pause := p.estimates(s, s.Forecast)
		return max(float64(delta)/float64(p.TargetDeltaMS),
			float64(pause-p.pause(0))/float64(p.MaxPauseMS-p.pause(0)))
	}
	prior := pressure(history[len(history)-3])
	for _, s := range history[len(history)-2:] {
		if pressure(s) < 0.95*prior {
			return false
		}
	}
	return pressure(latest) >= 0.95*prior
}

func (c *controller) liveRound(e endpoints, tr *tracker, i int, deadline time.Time, window *feedbackWindow) (memory, disk stats, err error) {
	j := c.state.Active
	dispatch := time.Now()
	done, err := c.paceRound(i)
	if done != nil && j.Policy.PaceMaxDelayMS > 0 {
		window.releaseCost = time.Since(dispatch)
	}
	if done != nil {
		defer func() { err = errors.Join(err, done()) }()
	}
	if err != nil {
		return
	}
	if !time.Now().Before(deadline) {
		return memory, disk, errors.New("pre-copy timeout, ingress still open")
	}
	defer window.watch(c)()
	if c.cfg.Workloads[j.Name].hasDisks() {
		at := time.Now()
		disk, err = j.transfer(e, "disk", i, false)
		if err != nil {
			return
		}
		tr.disk.observe(j.Name, at, disk)
	}
	at := time.Now()
	err = j.measure(fmt.Sprintf("predump-%d", i), func() error {
		_, err := e.call(j.From.Node, Request{Op: "predump", Round: i})
		return err
	})
	if err != nil {
		return
	}
	memory, err = j.transfer(e, "memory", i, false)
	if err == nil {
		tr.memory.observe(j.Name, at, memory)
	}
	return
}

func (j *Job) ready(e endpoints, rounds int) error {
	return j.measure("ready", func() error {
		hosts := [2]string{j.From.Node, j.To.Node}
		return parallel(len(hosts), func(i int) error {
			_, err := e.call(hosts[i], Request{Op: "ready", Round: rounds})
			return err
		})
	})
}

func (c *controller) preCopy(e endpoints, tr *tracker) error {
	j := c.state.Active
	p := j.Policy
	if p == nil {
		return errors.New("missing migration policy")
	}
	start := time.Now()
	deadline := start.Add(time.Duration(p.MaxSeconds) * time.Second)
	var err error
	j.InitialFeedback, err = c.observeApplication(*j)
	observationCost := time.Since(start)
	if err != nil {
		return errors.Join(err, c.checkpoint("preparing"))
	}
	for i := 0; i < p.MaxRounds; i++ {
		if !time.Now().Before(deadline) {
			return errors.New("pre-copy timeout, ingress still open")
		}
		var window feedbackWindow
		memory, disk, err := c.liveRound(e, tr, i, deadline, &window)
		if err != nil {
			return err
		}
		now := time.Now()
		sample := p.sample(j.Rounds, memory, disk, now.Sub(start))
		// Workers cannot take another pre-dump after "ready". Reserve
		// the last observed hook cost and any lease release while another
		// live pass is still possible. Later checks use actual elapsed time.
		if p.ForecastLeadMS > 0 && p.feedbackEnabled() {
			sample.ReadyHooksMS = ms(observationCost + window.releaseCost)
		}
		stop := now.Add(time.Duration(p.ForecastLeadMS+sample.ReadyHooksMS) * time.Millisecond)
		sample.Forecast = tr.forecast(*p, sample, stop)
		if p.ForecastLeadMS > 0 {
			sample.Decision = p.decision(j.Rounds, sample, now.Sub(start))
		}
		// On the last pass, take the boundary sample after both workers
		// are ready. A second, earlier observation here would leave the
		// source dirtying memory for another hook round trip.
		var readyErr error
		if window.err == nil && sample.Decision == "cutover" {
			readyErr = j.ready(e, i+1)
		}
		if window.err == nil && readyErr == nil {
			observing := time.Now()
			feedback, feedbackErr := c.observeApplication(*j)
			observationCost = time.Since(observing)
			if sample.Decision == "cutover" {
				j.BeforeHold = feedback
			}
			window.add(feedback, feedbackErr)
		}
		sample.Feedback = window.peak
		if pace := j.Pacing; pace != nil && pace.Round == i {
			sample.PaceDelayMS = pace.DelayMS
			sample.PaceElapsedMS = pace.ElapsedMS
		}
		if readyErr != nil {
			sample.Decision = "readiness-failed"
		} else if window.err != nil {
			sample.Decision = "pressure"
		} else if !time.Now().Before(deadline) {
			sample.Decision = "timeout"
		}
		sample.NextDelayMS = j.nextDelay(sample)
		sample.PaceNext = sample.NextDelayMS > 0
		j.Rounds = append(j.Rounds, sample)
		if err = c.saveState(); err != nil {
			return errors.Join(readyErr, window.err, err)
		}
		if c.log != nil {
			_ = json.NewEncoder(c.log).Encode(map[string]any{"time": time.Now().UTC(), "workload": j.Name, "id": j.ID, "phase": "preparing", "sample": sample})
		}
		if err := errors.Join(readyErr, window.err); err != nil {
			return err
		}
		switch sample.Decision {
		case "cutover":
			return nil
		case "baseline", "continue":
		default:
			delta, pause := p.estimates(sample, sample.Forecast)
			return fmt.Errorf("pre-copy did not converge (%s): delta %d ms, estimated pause %d ms, ingress still open", sample.Decision, delta, pause)
		}
	}
	return errors.New("pre-copy exhausted")
}
