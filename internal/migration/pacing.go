package migration

import (
	"errors"
	"fmt"
	"time"
)

// The ingress owns each timer. A controller crash, wedged stream or lost
// acknowledgement must never leave a persistent workload limit.
type Pacing struct {
	Round     int   `json:"round"`
	Count     int   `json:"count,omitempty"`
	DelayMS   int64 `json:"delayMs,omitempty"`
	Released  bool  `json:"released"`
	ElapsedMS int64 `json:"elapsedMs,omitempty"`
}

type Feedback struct {
	Healthy   bool  `json:"healthy"`
	LatencyMS int64 `json:"latencyMs"`
	InFlight  int   `json:"inFlight"`
}

func (p Policy) feedbackEnabled() bool {
	return p.PaceMaxDelayMS != 0 || p.MaxInFlight != 0 || p.MaxLatencyMS != 0
}

func (p Policy) validatePacing() error {
	if p.PaceDelayMS < 0 || p.PaceDelayMS > 250 || p.PaceDelayMS == 0 && p.PaceLeaseMS != 0 ||
		p.PaceDelayMS > 0 && (p.PaceLeaseMS < max(100, p.PaceDelayMS, p.PaceMaxDelayMS) || p.PaceLeaseMS > 30000) {
		return errors.New("pacing requires paceDelayMs of 1..250 and a paceLeaseMs of 100..30000 at least as long as the largest delay")
	}
	if p.PaceMaxDelayMS != 0 && (p.PaceDelayMS <= 0 || p.PaceMaxDelayMS < p.PaceDelayMS || p.PaceMaxDelayMS > 250) {
		return errors.New("progressive pacing requires a positive paceDelayMs and a paceMaxDelayMs between that delay and 250")
	}
	if p.feedbackEnabled() && (p.MaxInFlight < 1 || p.MaxInFlight > 65535 || p.MaxLatencyMS <= max(p.PaceDelayMS, p.PaceMaxDelayMS) || p.MaxLatencyMS > 999) {
		return errors.New("feedback requires maxInFlight of 1..65535 and maxLatencyMs of 1..999 above the largest delay")
	}
	return nil
}

func (c *controller) observeApplication(j Job) (*Feedback, error) {
	p := j.Policy
	if !p.feedbackEnabled() {
		return nil, nil
	}
	if c.observe == nil {
		return nil, errors.New("application feedback requires an observe hook")
	}
	f, err := c.observe(j)
	if err != nil {
		return nil, fmt.Errorf("application feedback: %w", err)
	}
	if !f.Healthy || f.LatencyMS < 0 || f.LatencyMS > p.MaxLatencyMS || f.InFlight < 0 || f.InFlight > p.MaxInFlight {
		return &f, fmt.Errorf("application pressure outside limits (healthy %t, latency %d ms, in-flight %d), ingress still open", f.Healthy, f.LatencyMS, f.InFlight)
	}
	return &f, nil
}

// A large cold service must not obscure a smaller saturated one. The
// same service and layer must be hot in two consecutive dirty windows.
func saturated(last, now layerForecast) bool {
	for name, rate := range now.Services {
		previous := last.Services[name]
		if rate.ObservedBytes*100 >= previous.ObservedBytes*95 && rate.CopyBPS > 0 && previous.CopyBPS > 0 && rate.DirtyBPS*5 >= rate.CopyBPS*4 &&
			previous.DirtyBPS*5 >= previous.CopyBPS*4 {
			return true
		}
	}
	return false
}

func (j *Job) shouldPace(s Sample) bool {
	p := j.Policy
	if p.PaceDelayMS == 0 || s.Decision != "continue" ||
		s.DeltaMS <= p.TargetDeltaMS || s.Forecast == nil || len(j.Rounds) < 2 ||
		s.Round+2 >= p.MaxRounds {
		return false
	}
	prev := j.Rounds[len(j.Rounds)-1]
	if prev.Forecast == nil || prev.DeltaMS <= p.TargetDeltaMS {
		return false
	}
	return saturated(prev.Forecast.Memory, s.Forecast.Memory) ||
		prev.Forecast.Disk != nil && s.Forecast.Disk != nil &&
			saturated(*prev.Forecast.Disk, *s.Forecast.Disk)
}

func (j *Job) nextDelay(s Sample) int64 {
	p := j.Policy
	var delay int64
	switch {
	case j.Pacing == nil:
		if !j.shouldPace(s) {
			return 0
		}
		delay = p.PaceDelayMS
	case p.PaceMaxDelayMS == 0 || s.Decision != "continue":
		return 0
	default:
		// A lease affects the *next* dirty window. Keep it continuous
		// during convergence. Ease off only near the transfer target.
		delay = j.Pacing.DelayMS
		prev := j.Rounds[len(j.Rounds)-1]
		// A shrinking multi-second pass can still consume too many
		// rounds while the workload dirties half a link's capacity.
		var load int64
		if f := s.Forecast; f != nil {
			load = f.Memory.LoadPct
			if f.Disk != nil {
				load = max(load, f.Disk.LoadPct)
			}
		}
		switch {
		case s.DeltaMS <= 2*p.TargetDeltaMS && s.DeltaMS < prev.DeltaMS &&
			p.pause(2*s.transferBudget(s.DeltaMS)) <= p.MaxPauseMS:
			delay = max(p.PaceDelayMS, delay/2)
		case s.DeltaMS*5 >= prev.DeltaMS*4 || load >= 40 && s.DeltaMS > 4*p.TargetDeltaMS:
			delay = min(p.PaceMaxDelayMS, delay*2)
		}
	}
	if f := s.Feedback; f != nil {
		// Allow for the delay already included in the observed latency.
		room := max(0, p.MaxLatencyMS-f.LatencyMS)
		delay = min(delay, s.PaceDelayMS+room)
		if f.InFlight*4 >= p.MaxInFlight*3 || f.LatencyMS*10 >= 9*p.MaxLatencyMS {
			delay = min(delay, room, max(s.PaceDelayMS, p.PaceDelayMS))
		}
	}
	if p.PaceMaxDelayMS == 0 && delay != p.PaceDelayMS {
		return 0
	}
	return delay
}

func (c *controller) unpace() error {
	j := c.state.Active
	if j.Pacing == nil || j.Pacing.Released {
		return nil
	}
	if err := c.hook(*j, "unpace", j.From.Node); err != nil {
		return err
	}
	j.Pacing.Released = true
	return nil
}

// Live rounds are the only place a lease may be issued. Save the new
// intent before dispatch, including when replacing an earlier lease.
func (c *controller) paceRound(i int) (func() error, error) {
	j := c.state.Active
	if i == 0 || !j.Rounds[i-1].PaceNext {
		return nil, c.unpace()
	}
	count := 1
	if j.Pacing != nil {
		count += j.Pacing.Count
	}
	j.Pacing = &Pacing{Round: i, Count: count, DelayMS: j.Rounds[i-1].NextDelayMS}
	if err := c.saveState(); err != nil {
		return nil, err
	}
	start := time.Now()
	done := func() error {
		var err error
		if j.Policy.PaceMaxDelayMS == 0 {
			err = c.unpace()
		}
		j.Pacing.ElapsedMS = ms(time.Since(start))
		return err
	}
	return done, c.hook(*j, "pace", j.From.Node)
}

func (j *Job) paceReleased() bool {
	return j.Pacing == nil || j.Pacing.Released
}

// Watch long transfers as well as the boundaries between them. Finish a
// stream already in flight before returning a pressure refusal. The
// observer only sees immutable hook inputs, never a live timing map.
type feedbackWindow struct {
	releaseCost time.Duration
	peak        *Feedback
	err         error
}

func (w *feedbackWindow) add(f *Feedback, err error) {
	if err != nil || w.peak == nil {
		w.peak, w.err = f, err
		return
	}
	w.peak.InFlight = max(w.peak.InFlight, f.InFlight)
	w.peak.LatencyMS = max(w.peak.LatencyMS, f.LatencyMS)
}

func (w *feedbackWindow) watch(c *controller) func() {
	j := c.state.Active
	if !j.Policy.feedbackEnabled() {
		return func() {}
	}
	input := Job{ID: j.ID, Name: j.Name, From: j.From, To: j.To, Policy: j.Policy, GuardHook: j.GuardHook}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				w.add(c.observeApplication(input))
				if w.err != nil {
					return
				}
			}
		}
	}()
	return func() { close(stop); <-done }
}
