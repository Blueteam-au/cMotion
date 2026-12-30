package plan

import (
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

// Lower bounds from the visible Pods only. Scheduler plugins, in-place
// resizing, projected overhead and future Pods can require
// more capacity. A positive remainder must never be treated as a reservation.
type Capacity struct {
	Resource         string `json:"resource"`
	Allocatable      string `json:"allocatable"`
	VisibleRequests  string `json:"visibleRequests"`
	IncomingRequests string `json:"incomingRequests"`
	Exceeds          bool   `json:"exceedsAllocatable"`
}

// FitsVisibleRequests rejects an incomplete or inconsistent estimate at a
// whole-node queue boundary. It never guarantees a subsequent scheduling.
func (r Report) FitsVisibleRequests(pending int) bool {
	if pending < 0 || len(r.Capacity) != 3 {
		return false
	}
	expected := map[string]bool{"cpu": true, "memory": true, "pods": true}
	for _, row := range r.Capacity {
		limit, lok := quantity(row.Allocatable)
		used, uok := quantity(row.VisibleRequests)
		incoming, iok := quantity(row.IncomingRequests)
		if !expected[row.Resource] || !lok || !uok || !iok || row.Exceeds || limit.Sign() <= 0 ||
			new(big.Rat).Add(used, incoming).Cmp(limit) > 0 ||
			row.Resource == "pods" && incoming.Cmp(big.NewRat(int64(pending), 1)) != 0 {
			return false
		}
		delete(expected, row.Resource)
	}
	seen := map[string]bool{}
	for _, d := range r.DriverCapacity {
		if d.Driver == "" || seen[d.Driver] || d.Exceeds || d.Visible < 0 || d.Incoming < 0 ||
			d.Limit < int64(d.Visible) || d.Limit-int64(d.Visible) < int64(d.Incoming) {
			return false
		}
		seen[d.Driver] = true
	}
	return true
}

var quantityPattern = regexp.MustCompile(`^([0-9]+(?:\.[0-9]+)?)([numkMGTPE]|[KMGTPE]i|[eE][+-]?[0-9]{1,2})?$`)

// Convert canonical API quantities to base units without float rounding.
// Unknown formats make the estimate unavailable.
func quantity(q string) (*big.Rat, bool) {
	m := quantityPattern.FindStringSubmatch(q)
	if m == nil || len(q) > 64 {
		return nil, false
	}
	n, ok := new(big.Rat).SetString(m[1])
	if !ok {
		return nil, false
	}
	s := m[2]
	var exp int
	switch {
	case s == "":
		return n, true
	case strings.HasSuffix(s, "i"):
		x := new(big.Int).Lsh(big.NewInt(1), uint(10*(strings.IndexByte("KMGTPE", s[0])+1)))
		return n.Mul(n, new(big.Rat).SetInt(x)), true
	case len(s) > 1:
		exp, _ = strconv.Atoi(s[1:])
	default:
		exp = map[string]int{"n": -9, "u": -6, "m": -3, "k": 3, "M": 6, "G": 9, "T": 12, "P": 15, "E": 18}[s]
	}
	scale, ok := new(big.Rat).SetString("1e" + strconv.Itoa(exp))
	if !ok {
		return nil, false
	}
	return n.Mul(n, scale), true
}

func request(resources map[string]string, resource string) (*big.Rat, bool) {
	if value, found := resources[resource]; found {
		return quantity(value)
	}
	return new(big.Rat), true
}

// An ordinary init container overlaps only already-started native sidecars.
// Every restartable init container also overlaps all ordinary containers.
// Mirror the v1.34 PodRequests calculation for CPU and memory.
func podRequest(p pod, resource string) (*big.Rat, bool) {
	if value, set := p.Spec.Resources.Requests[resource]; set {
		return quantity(value)
	}
	peak, running := new(big.Rat), new(big.Rat)
	for _, c := range p.Spec.InitContainers {
		x, ok := request(c.Resources.Requests, resource)
		if !ok {
			return nil, false
		}
		x.Add(x, running)
		if x.Cmp(peak) > 0 {
			peak.Set(x)
		}
		if c.RestartPolicy == "Always" {
			running.Set(x)
		} else if c.RestartPolicy != "" {
			return nil, false
		}
	}
	for _, c := range p.Spec.Containers {
		x, ok := request(c.Resources.Requests, resource)
		if !ok {
			return nil, false
		}
		running.Add(running, x)
	}
	if running.Cmp(peak) > 0 {
		peak.Set(running)
	}
	return peak, true
}

func total(pods []pod, resource string) (*big.Rat, bool) {
	total := new(big.Rat)
	for _, p := range pods {
		if resource == "pods" {
			total.Add(total, big.NewRat(1, 1))
			continue
		}
		overhead, ok := request(p.Spec.Overhead, resource)
		if !ok {
			return nil, false
		}
		needed, ok := podRequest(p, resource)
		if !ok {
			return nil, false
		}
		total.Add(total, overhead)
		total.Add(total, needed)
	}
	return total, true
}

func units(x *big.Rat) string {
	return strings.TrimRight(strings.TrimRight(x.FloatString(9), "0"), ".")
}

func (i inventory) capacity(r *Report, selected []pod) {
	var resident, incoming []pod
	pods := i.pods
	if i.topology != nil {
		pods = i.topology.pods
	}
	for _, p := range pods {
		if p.Spec.NodeName == i.To && p.Status.Phase != "Succeeded" && p.Status.Phase != "Failed" {
			resident = append(resident, p)
		}
	}
	for index, p := range selected {
		switch r.Pods[index].Strategy {
		case "retain-daemonset", "terminal", "retain-mirror":
			continue
		}
		if p.Spec.NodeName != i.To {
			incoming = append(incoming, p)
		}
	}
	for _, resource := range []string{"cpu", "memory", "pods"} {
		limit, lok := quantity(r.Allocatable[resource])
		used, uok := total(resident, resource)
		needed, nok := total(incoming, resource)
		if !lok || !uok || !nok {
			r.Blockers = append(r.Blockers, "cannot estimate destination "+resource)
			continue
		}
		exceeds := new(big.Rat).Add(used, needed).Cmp(limit) > 0
		r.Capacity = append(r.Capacity, Capacity{resource, units(limit), units(used), units(needed), exceeds})
		if exceeds {
			r.Blockers = append(r.Blockers, "visible and incoming requests exceed allocatable "+resource)
		}
	}
}
