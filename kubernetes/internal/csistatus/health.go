package csistatus

import "slices"

// Health is optional evidence from NodeGetVolumeStats. Counters may be
// volatile, cached, or cover the whole filesystem behind a small PVC.
// Keep only the observed units, condition and exact publication keys.
type Health struct {
	Worker    string    `json:"worker"`
	Condition bool      `json:"volumeCondition"`
	Volumes   []Reading `json:"volumes"`
}

type Reading struct {
	Pod    string `json:"pod"`
	PV     string `json:"pv"`
	Volume string `json:"volume"`
	Bytes  bool   `json:"bytes"`
	Inodes bool   `json:"inodes"`
	Status string `json:"status"`
}

const (
	Normal     = "normal"
	Abnormal   = "abnormal"
	Unreported = "unreported"
)

func (h *Health) valid() bool {
	if h == nil {
		return true
	}
	if !key.MatchString(h.Worker) || len(h.Volumes) == 0 || len(h.Volumes) > MaxVolumes {
		return false
	}
	seenPV, seenVolume := map[string]bool{}, map[string]bool{}
	for _, v := range h.Volumes {
		if !key.MatchString(v.Pod) || !key.MatchString(v.PV) || !key.MatchString(v.Volume) || v.Volume == VolumeID("") ||
			seenPV[v.PV] || seenVolume[v.Volume] || !slices.Contains([]string{Normal, Abnormal, Unreported}, v.Status) ||
			h.Condition != (v.Status != Unreported) || !h.Condition && !v.Bytes && !v.Inodes {
			return false
		}
		seenPV[v.PV], seenVolume[v.Volume] = true, true
	}
	return true
}
