package plan

import (
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

// Lower bounds from the visible Pods only. Scheduler plugins, init container
// overlap, in-place resizing, projected overhead and future Pods can require
// more capacity. A positive remainder must never be treated as a reservation.
type Capacity struct {
	Resource         string `json:"resource"`
	Allocatable      string `json:"allocatable"`
	VisibleRequests  string `json:"visibleRequests"`
	IncomingRequests string `json:"incomingRequests"`
	Exceeds          bool   `json:"exceedsAllocatable"`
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

func total(pods []pod, resource string) (*big.Rat, bool) {
	total := new(big.Rat)
	add := func(s string) bool {
		if s == "" {
			return true
		}
		x, ok := quantity(s)
		if ok {
			total.Add(total, x)
		}
		return ok
	}
	for _, p := range pods {
		if resource == "pods" {
			total.Add(total, big.NewRat(1, 1))
			continue
		}
		if !add(p.Spec.Overhead[resource]) {
			return nil, false
		}
		if request, ok := p.Spec.Resources.Requests[resource]; ok {
			if !add(request) {
				return nil, false
			}
			continue
		}
		for _, c := range p.Spec.Containers {
			if !add(c.Resources.Requests[resource]) {
				return nil, false
			}
		}
	}
	return total, true
}

func units(x *big.Rat) string {
	return strings.TrimRight(strings.TrimRight(x.FloatString(9), "0"), ".")
}

func (i inventory) capacity(r *Report, selected []pod) {
	var resident, incoming []pod
	for _, p := range i.pods {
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
