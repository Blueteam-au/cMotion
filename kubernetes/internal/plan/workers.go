package plan

import (
	"errors"
	"slices"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/workerstatus"
)

// WorkerCheck compares a single source with the plan destination. A
// positive result covers only the observed fields, never CRIU support
// for a specific process or effective host security policy.
type WorkerCheck struct {
	Source          Identity `json:"source"`
	DistinctBoot    bool     `json:"distinctBoot"`
	Kernel          bool     `json:"kernelMatch"`
	CPU             bool     `json:"cpuMatch"`
	Count           bool     `json:"processorCountMatch"`
	PageSize        bool     `json:"pageSizeMatch"`
	Cgroup          bool     `json:"cgroupControllersMatch"`
	SecurityModules string   `json:"securityModules"`
	CRIU            bool     `json:"criuMatch"`
	Runc            bool     `json:"runcMatch"`
}

// Matches requires all observed checks including distinct Linux boots.
// Identical security module names do not imply identical policy.
func (q WorkerCheck) Matches() bool {
	return q.DistinctBoot && q.Kernel && q.CPU && q.Count && q.PageSize && q.Cgroup &&
		q.SecurityModules == "same-names" && q.CRIU && q.Runc
}

func (i inventory) compareWorkers(names []string, r *Report) error {
	if i.Workers == nil {
		return nil
	}
	invalid := errors.New("require fresh worker observations for exactly the selected node names, UIDs, kernels and boots")
	if len(i.Workers) != len(names) || len(names) < 2 {
		return invalid
	}
	observed := map[string]workerstatus.Receipt{}
	seen := map[string]bool{}
	now := time.Now()
	first, last := i.Workers[0].ObservedAtMS, i.Workers[0].ObservedAtMS
	for _, row := range i.Workers {
		n := i.nodes[row.Node]
		info := n.Status.NodeInfo
		first, last = min(first, row.ObservedAtMS), max(last, row.ObservedAtMS)
		if last-first > 30000 || !slices.Contains(names, row.Node) || observed[row.Node].Node != "" || seen[row.UID] ||
			n.Metadata.DeletionTimestamp != "" || info.OperatingSystem != "linux" ||
			!row.Matches(n.Metadata.Name, n.Metadata.UID, info.BootID, info.Architecture, info.KernelVersion, now) {
			return invalid
		}
		observed[row.Node] = row
		seen[row.UID] = true
	}
	dest := observed[i.To]
	sources := slices.Clone(names)
	slices.Sort(sources)
	for _, name := range sources {
		if name == i.To {
			continue
		}
		src := observed[name]
		q := WorkerCheck{
			Source:       ref("Node", i.nodes[name].Metadata),
			DistinctBoot: src.Boot != dest.Boot, Kernel: src.Kernel == dest.Kernel && src.Arch == dest.Arch,
			CPU: src.CPU == dest.CPU, Count: src.Processors == dest.Processors, PageSize: src.PageBytes == dest.PageBytes,
			Cgroup: src.Controllers == dest.Controllers, CRIU: src.CRIU == dest.CRIU, Runc: src.Runc == dest.Runc,
			SecurityModules: "unobserved",
		}
		if src.LSM != "" && dest.LSM != "" {
			q.SecurityModules = "different"
			if src.LSM == dest.LSM {
				q.SecurityModules = "same-names"
			}
		}
		r.WorkerChecks = append(r.WorkerChecks, q)
		if !q.Matches() {
			reason := "worker compatibility differs or remains unverified on " + name
			r.Blockers = append(r.Blockers, reason)
			for j := range r.Pods {
				if r.Pods[j].From == name && r.Pods[j].Strategy != "retain-daemonset" && r.Pods[j].Strategy != "terminal" {
					r.Pods[j].block(reason)
				}
			}
		}
	}
	r.Requirements = append(r.Requirements, "recheck CPU affinity, effective security policy, selected executable paths, CRIU features and workload-specific restore on the destination")
	return nil
}
