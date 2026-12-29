package migration

import (
	"math"
	"time"
)

// The controller timestamps the start of a disk pass and of a pre-dump
// independently. Each layer has a different age by the time writes stop.
type trackingWindow struct {
	limits       map[string]int64
	at           time.Time
	intervalMS   int64
	base, latest map[string]memberStats
}

func (w *trackingWindow) observe(name string, at time.Time, s stats) {
	w.latest = s.members
	if w.latest == nil {
		w.latest = map[string]memberStats{name: {Bytes: s.Bytes, ElapsedMS: ms(s.Elapsed), PayloadMS: ms(s.Payload)}}
	}
	if w.at.IsZero() {
		w.base = w.latest
	} else {
		w.intervalMS = max(1, ms(at.Sub(w.at)))
	}
	w.at = at
}

type changeRate struct {
	ObservedBytes int64 `json:"observedBytes"`
	DirtyBPS      int64 `json:"dirtyBytesPerSec"`
	CopyBPS       int64 `json:"copyBytesPerSec"`
	FinalBytes    int64 `json:"finalBytes"`
}

type layerForecast struct {
	IntervalMS int64                 `json:"intervalMs"`
	HorizonMS  int64                 `json:"horizonMs"`
	Services   map[string]changeRate `json:"services"`
	FinalBytes int64                 `json:"finalBytes"`
	LoadPct    int64                 `json:"loadPct"`
	GrowthMS   int64                 `json:"growthMs"`
}

type Forecast struct {
	Memory  layerForecast  `json:"memory"`
	Disk    *layerForecast `json:"disk,omitempty"`
	DeltaMS int64          `json:"deltaMs"`
	PauseMS int64          `json:"pauseMs"`
}

type tracker struct {
	memory, disk trackingWindow
}

func newTracker(name string, w Workload) *tracker {
	tr := &tracker{}
	tr.memory.limits = map[string]int64{}
	tr.disk.limits = map[string]int64{}
	if w.project == nil {
		tr.memory.limits[name] = int64(w.MemoryMiB+128) * mib
		tr.disk.limits[name] = w.diskBytes()
	} else {
		for _, m := range w.project.members {
			tr.memory.limits[m.name] = int64(m.spec.MemoryMiB+128) * mib
			for _, mount := range m.mounts {
				tr.disk.limits[m.name] += int64(mount.volume.SizeMiB) * mib
			}
		}
	}
	return tr
}

func (w trackingWindow) predict(stop time.Time, memory, capped bool) layerForecast {
	f := layerForecast{IntervalMS: w.intervalMS, HorizonMS: max(0, ms(stop.Sub(w.at))), Services: map[string]changeRate{}}
	for name, live := range w.latest {
		base := w.base[name]
		// A paced or empty disk baseline cannot establish unrestricted throughput.
		if capped || base.Bytes == 0 {
			base = live
		}
		cost := base.PayloadMS
		if memory {
			cost = base.ElapsedMS
		}
		rate := changeRate{ObservedBytes: live.Bytes, DirtyBPS: live.Bytes * 1000 / w.intervalMS}
		// Volatile page and changed block counts are interval samples, not
		// cumulative writes. A final layer cannot exceed its stream limits.
		rate.FinalBytes = int64(math.Ceil(float64(live.Bytes) * float64(f.HorizonMS) / float64(w.intervalMS)))
		if limit := w.limits[name]; limit > 0 {
			rate.FinalBytes = min(limit, rate.FinalBytes)
		}
		if base.Bytes > 0 && cost > 0 {
			rate.CopyBPS = base.Bytes * 1000 / cost
			atRate := float64(cost) / float64(base.Bytes)
			f.LoadPct = max(f.LoadPct, int64(100*float64(live.Bytes)*atRate/float64(w.intervalMS)))
			// Only charge for growth above the measured pass. Parallel services
			// overlap within a layer. Disk and memory run in sequence.
			extra := math.Ceil(float64(rate.FinalBytes-live.Bytes) * atRate)
			f.GrowthMS = max(f.GrowthMS, int64(extra))
		}
		f.Services[name] = rate
		f.FinalBytes += rate.FinalBytes
	}
	return f
}

func (tr *tracker) forecast(p Policy, s Sample, stop time.Time) *Forecast {
	if tr.memory.intervalMS == 0 {
		return nil
	}
	f := &Forecast{Memory: tr.memory.predict(stop, true, false)}
	growth := f.Memory.GrowthMS
	if tr.disk.intervalMS > 0 {
		disk := tr.disk.predict(stop, false, p.BaselineDiskMiBPS > 0)
		f.Disk = &disk
		growth += disk.GrowthMS
	}
	f.DeltaMS = s.DeltaMS + growth
	f.PauseMS = p.pause(s.transferBudget(f.DeltaMS))
	return f
}

func (p Policy) pause(transferMS int64) int64 {
	return p.DrainMS + p.OverheadMS + (5*transferMS+3)/4
}

// Shadow forecasts never change admission. Enforcement can only tighten
// the existing limits, including the second check after the actual drain.
func (p Policy) estimates(s Sample, f *Forecast) (delta, pause int64) {
	if p.ForecastLeadMS > 0 && f != nil {
		return max(s.DeltaMS, f.DeltaMS), max(s.EstimatedPauseMS, f.PauseMS)
	}
	return s.DeltaMS, s.EstimatedPauseMS
}

// Before the hold, project through the expected drain. Once ingress is
// held, use actual elapsed time and charge it once against the pause limit.
func (j *Job) fitsCutover(tr *tracker, hold time.Time) bool {
	last := j.Rounds[len(j.Rounds)-1]
	p := j.Policy
	stop := time.Now()
	heldMS := p.DrainMS
	if hold.IsZero() {
		stop = stop.Add(time.Duration(p.ForecastLeadMS) * time.Millisecond)
	} else {
		heldMS = ms(stop.Sub(hold))
	}
	j.FinalForecast = tr.forecast(*p, last, stop)
	delta, pause := p.estimates(last, j.FinalForecast)
	total := heldMS + pause - p.DrainMS
	if !hold.IsZero() && j.Downtime != nil {
		j.Downtime.BeforeStopMS = heldMS
		j.Downtime.ProjectedMS = total
	}
	return delta <= p.TargetDeltaMS && total <= p.MaxPauseMS
}
