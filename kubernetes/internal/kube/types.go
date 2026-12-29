// Package kube implements the Kubernetes API for cMotion-managed host workloads.
package kube

import (
	"crypto/sha256"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	group      = "cmotion.blueteam.au"
	version    = group + "/v1alpha1"
	workloads  = "motionworkloads." + group
	migrations = "migrations." + group
)

var (
	namePattern       = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)
	generationPattern = regexp.MustCompile(`^[a-f0-9]{32}$`)
)

func ValidName(name string) bool { return namePattern.MatchString(name) }

type Metadata struct {
	Name         string     `json:"name,omitempty"`
	Namespace    string     `json:"namespace,omitempty"`
	GenerateName string     `json:"generateName,omitempty"`
	UID          string     `json:"uid,omitempty"`
	Version      string     `json:"resourceVersion,omitempty"`
	Generation   int64      `json:"generation,omitempty"`
	Created      *time.Time `json:"creationTimestamp,omitempty"`
	Deleted      *time.Time `json:"deletionTimestamp,omitempty"`
}

type Workload struct {
	Metadata Metadata       `json:"metadata"`
	Spec     WorkloadSpec   `json:"spec"`
	Status   WorkloadStatus `json:"status"`
}

type WorkloadSpec struct {
	Nodes []string `json:"nodes"`
}

type WorkloadStatus struct {
	ObservedGeneration int64  `json:"observedGeneration"`
	Phase              string `json:"phase"`
	Owner              string `json:"owner,omitempty"`
	OwnerGeneration    string `json:"ownerGeneration,omitempty"`
}

type Migration struct {
	APIVersion string   `json:"apiVersion"`
	Kind       string   `json:"kind"`
	Metadata   Metadata `json:"metadata"`
	Spec       Spec     `json:"spec"`
	Status     *Status  `json:"status,omitempty"`
}

type Spec struct {
	Action           string `json:"action"`
	Workload         string `json:"workload"`
	Source           string `json:"source"`
	SourceGeneration string `json:"sourceGeneration"`
	Target           string `json:"target"`
	Profile          string `json:"profile,omitempty"`
	MaxPauseMS       int64  `json:"maxPauseMs,omitempty"`
}

type Status struct {
	ObservedGeneration int64  `json:"observedGeneration"`
	Phase              string `json:"phase"`
	Reason             string `json:"reason"`
	TransactionID      string `json:"transactionID,omitempty"`
	Rounds             int    `json:"rounds,omitempty"`
	DeltaMS            int64  `json:"deltaMs,omitempty"`
	TargetDeltaMS      int64  `json:"targetDeltaMs,omitempty"`
	EstimatedPauseMS   int64  `json:"estimatedPauseMs,omitempty"`
	PauseMS            *int64 `json:"pauseMs,omitempty"`
	PauseLimitMS       int64  `json:"pauseLimitMs,omitempty"`
	PauseOutcome       string `json:"pauseOutcome,omitempty"`
	GuardPhase         string `json:"guardPhase,omitempty"`
}

func (s Spec) valid() bool {
	return (s.Action == "Check" || s.Action == "Move") &&
		namePattern.MatchString(s.Workload) && namePattern.MatchString(s.Source) &&
		namePattern.MatchString(s.Target) && s.Source != s.Target && generationPattern.MatchString(s.SourceGeneration) &&
		slices.Contains([]string{"", "balanced", "ultra-low-latency", "availability", "maintenance"}, s.Profile) &&
		s.MaxPauseMS >= 0 && s.MaxPauseMS <= 999
}

func (m Migration) transactionID() string {
	if m.Spec.Action != "Move" || m.Metadata.UID == "" {
		return ""
	}
	// The UID comes from the API server. Deleting and recreating the same
	// name gets a different ID, but a restarted operator finds the same job.
	sum := sha256.Sum256([]byte(group + "/" + m.Metadata.UID))
	return fmt.Sprintf("%x", sum[:16])
}

func (s Spec) arguments(id string) []string {
	args := []string{"--if-owner", s.Source + "/" + s.SourceGeneration}
	if id != "" {
		args = append(args, "--transaction-id", id)
	}
	if s.Profile != "" {
		args = append(args, "--profile", s.Profile)
	}
	if s.MaxPauseMS != 0 {
		args = append(args, "--max-pause-ms", strconv.FormatInt(s.MaxPauseMS, 10))
	}
	return append(args, strings.ToLower(s.Action), s.Workload, s.Target)
}

// Only project public migration facts from the local journal. Never publish
// the controller's configuration, hook paths, process data or diagnostics.
type State struct {
	Owners  map[string]Owner `json:"owners"`
	Stopped map[string]bool  `json:"stopped"`
	Active  *Job             `json:"active"`
	Last    *Job             `json:"last"`
}

type Owner struct {
	Node       string `json:"node"`
	Generation string `json:"generation"`
}

type Job struct {
	Ended        time.Time        `json:"ended"`
	ID           string           `json:"id"`
	Workload     string           `json:"workload"`
	From         Owner            `json:"from"`
	To           Owner            `json:"to"`
	Phase        string           `json:"phase"`
	DurationMS   map[string]int64 `json:"durationMs"`
	ColdRecovery bool             `json:"coldRecovery"`
	GuardPhase   string           `json:"guardPhase"`
	Rounds       []Round          `json:"rounds"`
	Policy       struct {
		MaxPauseMS    int64 `json:"maxPauseMs"`
		TargetDeltaMS int64 `json:"targetDeltaMs"`
		AutoRecover   bool  `json:"autoRecover"`
	} `json:"policy"`
	Downtime struct {
		Outcome string `json:"outcome"`
	} `json:"downtime"`
}

type Round struct {
	Decision         string `json:"decision"`
	DeltaMS          int64  `json:"deltaMs"`
	EstimatedPauseMS int64  `json:"estimatedPauseMs"`
}
