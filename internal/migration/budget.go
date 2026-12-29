package migration

import (
	"errors"
	"time"
)

const maxPauseMS = 999

var errPauseBudget = errors.New("require preferredPauseMs within maxPauseMs, maxPauseMs within the profile ceiling (at most 999 ms), and room for transfer after drainMs and overheadMs")

// Profiles select a residual transfer target and a total admission ceiling.
// A move can always tighten the ceiling. No profile admits a full second.
func (p Policy) profile() (delta, limit int64) {
	switch p.Profile {
	case "ultra-low-latency":
		return 35, 500
	case "balanced":
		return 50, maxPauseMS
	case "availability":
		return 100, maxPauseMS
	case "maintenance":
		return 200, maxPauseMS
	default:
		return 0, 0
	}
}

func (p Policy) budgetDefaults() Policy {
	if p.Profile == "" {
		p.Profile = "balanced"
	}
	delta, limit := p.profile()
	if p.TargetDeltaMS == 0 {
		p.TargetDeltaMS = delta
	}
	if p.MaxPauseMS == 0 {
		p.MaxPauseMS = limit
	}
	if p.PreferredPauseMS == 0 {
		p.PreferredPauseMS = min(500, p.MaxPauseMS)
	}
	if p.DrainMS == 0 {
		p.DrainMS = 50
	}
	if p.OverheadMS == 0 {
		p.OverheadMS = 400
	}
	return p
}

func (p Policy) validateBudget() error {
	_, limit := p.profile()
	if limit == 0 {
		return errors.New("migration profile must be ultra-low-latency, balanced, availability or maintenance")
	}
	if p.MaxPauseMS > limit || p.PreferredPauseMS < 1 || p.PreferredPauseMS > p.MaxPauseMS ||
		p.DrainMS <= 0 || p.DrainMS >= p.MaxPauseMS-p.OverheadMS {
		return errPauseBudget
	}
	return nil
}

// Spend an extra live pass to reach the preferred budget, or to buy
// headroom when pacing is working near the hard limit. Never extrapolate
// a full baseline as a trend.
func (p Policy) preferAnother(history []Sample, s Sample, delta, pause int64) bool {
	if pause <= p.PreferredPauseMS || len(history) < 2 || s.Round+1 >= p.MaxRounds {
		return false
	}
	last := history[len(history)-1]
	prev, _ := p.estimates(last, last.Forecast)
	if prev <= 0 || delta*100 >= prev*95 {
		return false
	}
	projected := (delta*delta + prev - 1) / prev
	next := p.pause(s.transferBudget(projected))
	if next <= p.PreferredPauseMS {
		return true
	}
	// Require enough predicted savings to at least double the remaining
	// headroom. Avoid prolonging a lease for marginal improvements.
	return p.PaceMaxDelayMS > 0 && last.PaceNext && next < pause && pause-next >= p.MaxPauseMS-pause
}

type Downtime struct {
	BeforeStopMS int64     `json:"beforeStopMs,omitempty"`
	ProjectedMS  int64     `json:"projectedMs,omitempty"`
	Started      time.Time `json:"started"`
	Outcome      string    `json:"outcome,omitempty"`
	Recovered    bool      `json:"recovered,omitempty"`
}

// End at the acknowledgement that traffic can flow again. If recovery
// retries an ambiguous activation, the result is a conservative upper
// bound from the persisted wall clock, not a measured client gap.
func (j *Job) finishDowntime() {
	d := j.Downtime
	if d == nil || d.Outcome != "" {
		return
	}
	elapsed := time.Since(d.Started)
	if elapsed < 0 {
		d.Outcome = "unknown"
		return
	}
	total := ms(elapsed)
	j.Timings["holdToActivate"] = total
	switch {
	case total <= j.Policy.PreferredPauseMS:
		d.Outcome = "preferred"
	case total <= j.Policy.MaxPauseMS:
		d.Outcome = "within-limit"
	default:
		d.Outcome = "over-limit"
	}
}

// Selecting a preset can tighten operator-specified thresholds. An explicit
// delta or pause flag can only narrow the resulting policy.
func (p Policy) forMove(profile string, delta, pause int64) (Policy, error) {
	if profile != "" {
		current := p.defaults()
		explicitDelta := p.TargetDeltaMS
		p.Profile = profile
		p.TargetDeltaMS, p.MaxPauseMS = p.profile()
		if explicitDelta != 0 {
			p.TargetDeltaMS = min(explicitDelta, p.TargetDeltaMS)
		}
		p.MaxPauseMS = min(current.MaxPauseMS, p.MaxPauseMS)
	}
	p = p.defaults()
	if delta < 0 || delta > p.TargetDeltaMS || pause < 0 || pause > p.MaxPauseMS {
		return Policy{}, errors.New("timing flags can only tighten the configured limits for move")
	}
	if delta > 0 {
		p.TargetDeltaMS = delta
	}
	if pause > 0 {
		p.MaxPauseMS = pause
	}
	p.PreferredPauseMS = min(p.PreferredPauseMS, p.MaxPauseMS)
	return p, p.validate()
}

// Use the previous successful crossing of this pair as a floor. Exclude
// cleanup, transfer wall time, and recovery retries. Never lower an
// operator reserve. Age out an anomalous observation after ten minutes.
func (p Policy) withHistory(next Job, last *Job) Policy {
	if last == nil || last.Name != next.Name || last.To != next.From || last.From.Node != next.To.Node ||
		last.Policy == nil || last.Policy.StageStopped != p.StageStopped || last.Phase != "committed" ||
		last.Downtime == nil || last.ColdRecovery || last.Downtime.Recovered || last.Ended == nil || time.Since(*last.Ended) > 10*time.Minute {
		return p
	}
	total, ok := last.Timings["holdToActivate"]
	transfer, measured := last.Timings["transfer-final"]
	if !ok || !measured {
		return p
	}
	drain := last.Timings["drain"] + last.Timings["sourceProbe"]
	p.DrainMS = max(p.DrainMS, drain)
	p.OverheadMS = max(p.OverheadMS, total-transfer-drain)
	return p
}
