package main

import "reflect"

// These fields concern the Kubernetes Pod. The OCI fingerprint separately
// binds the effective container resources and the running process.
type workloadPolicy struct {
	Selector    map[string]string
	Affinity    map[string]any
	Resources   map[string]map[string]string
	Tolerations []map[string]any
	Readiness   map[string]any
}

func (s state) initialPolicy() bool {
	if s.ReservedPolicy != nil || s.ReadyPolicy != nil || s.PublishedPolicy != nil {
		return false
	}
	p := s.OriginalPolicy
	if p == nil {
		return true
	}
	_, pinned := p.Selector["kubernetes.io/hostname"]
	socket, _ := p.Readiness["tcpSocket"].(map[string]any)
	return !pinned && len(p.Selector) != 0 && p.Affinity["nodeAffinity"] != nil && len(p.Tolerations) != 0 &&
		len(p.Resources["requests"]) != 0 && len(p.Resources["limits"]) != 0 && !s.DirectTCP && s.Group == nil &&
		len(socket) == 1 && socket["port"] == float64(6379) && p.Readiness["exec"] == nil &&
		p.Readiness["grpc"] == nil && p.Readiness["httpGet"] == nil
}

func (s state) preservesPolicy(n state) bool {
	// Observations arrive exactly once. Rollback before admission has no
	// replacement to inspect. A published owner must retain all receipts.
	same := func(phase string, before, next *workloadPolicy) bool {
		if n.Phase == phase {
			return before == nil && reflect.DeepEqual(s.OriginalPolicy, next)
		}
		return reflect.DeepEqual(before, next)
	}
	return reflect.DeepEqual(s.OriginalPolicy, n.OriginalPolicy) &&
		same("Reserved", s.ReservedPolicy, n.ReservedPolicy) &&
		same("Commit", s.ReadyPolicy, n.ReadyPolicy) &&
		same("Activated", s.PublishedPolicy, n.PublishedPolicy)
}
