package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	"github.com/Blueteam-au/cMotion/internal/migration"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// The independent submitter is a trusted observer in the disposable lab.
// Kubernetes Status has no UID binding. The submitter must compare this
// order with the blocked reservation and use both delete preconditions.
// An acceptance never substitutes for proving the entire source UID gone.
type evictionOrder struct {
	Tx           string        `json:"tx"`
	NamespaceUID string        `json:"namespaceUID"`
	Source       plan.Identity `json:"source"`
	ContainerID  string        `json:"containerID"`
	CandidateUID string        `json:"candidateUID"`
	CandidateID  string        `json:"candidateID"`
	FinalDigest  string        `json:"finalDigest"`
}

type evictionReceipt struct {
	Order      evictionOrder `json:"order"`
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Status     string        `json:"status"`
	Code       int           `json:"code"`
	ElapsedUS  int64         `json:"elapsedUs"`
}

// Only called after checking the scope, reservation and three layers.
func (s state) evictionOrder() evictionOrder {
	return evictionOrder{s.Tx, s.Namespace, *s.PodEviction, s.Source.ID, s.Candidate.UID, s.Candidate.ID, s.Rounds[2].Digest}
}

func (s state) hasEvictionEvidence() bool {
	r := s.EvictionReceipt
	if !s.WitnessEviction {
		return r == nil
	}
	if s.App != "memory" || s.Source.Name != s.App || s.Source.Container != "memcached" ||
		s.restartPolicy() != "OnFailure" || s.Source.Node != "worker-a" ||
		s.Target != "worker-b" || s.SourceRuntime.CRI.Namespace != "motion-runtime" ||
		s.Origin != (origin{}) || s.Control != nil || s.RetirementMode != "" {
		return false
	}
	if !s.PodEvicted {
		return r == nil && s.ToPodEvictedMS == 0 && (s.PodEviction == nil || s.Phase == "Evicting")
	}
	return r != nil && r.Order == s.evictionOrder() && r.APIVersion == "v1" && r.Kind == "Status" &&
		r.Status == "Success" && (r.Code == 0 || r.Code == 200 || r.Code == 201) &&
		s.ToFrozenMS > 0 && s.ToPodEvictedMS > s.ToFrozenMS && s.ToPodEvictedMS == float64(r.ElapsedUS)/1000
}

// Keep the decision lock across exactly one request. A dead submitter,
// ambiguous response or failed write leaves Submitting on disk. Nobody
// may issue another order, release the destination or thaw that source.
func (l *ledger) witnessEviction(path, tx string, in io.Reader, out io.Writer) error {
	var s state
	var raw map[string]json.RawMessage
	if json.Unmarshal(l.Current, &s) != nil || s.Tx != tx || s.Namespace != l.Namespace || !l.Seen[tx] ||
		l.Owners == nil || l.Submitting != "" || s.Phase != "Evicting" || !s.WitnessEviction ||
		!s.validPodScope() || s.ToFrozenMS <= 0 || json.Unmarshal(l.Current, &raw) != nil ||
		string(raw["phase"]) != `"Evicting"` || raw["evictionReceipt"] != nil ||
		raw["podEvicted"] != nil || raw["toPodEvictedMs"] != nil {
		return errors.New("missing independent eviction reservation")
	}
	l.Submitting = tx
	if err := migration.SaveJournal(path, l); err != nil {
		return err
	}
	if err := json.NewEncoder(out).Encode(s.evictionOrder()); err != nil {
		return err
	}
	const max = 4096
	data, err := io.ReadAll(io.LimitReader(in, max+1))
	var r evictionReceipt
	if err != nil || len(data) > max || json.Unmarshal(data, &r) != nil {
		return errors.New("missing eviction reply")
	}
	// The trusted producer emits compact JSON in wire order. Reject
	// omitted, unknown, case-folded or repeated fields, including code.
	encoded, err := json.Marshal(r)
	if err != nil || !bytes.Equal(data, encoded) {
		return errors.New("noncanonical eviction reply")
	}
	raw["evictionReceipt"] = encoded
	raw["phase"] = json.RawMessage(`"Evicted"`)
	raw["podEvicted"] = json.RawMessage("true")
	raw["toPodEvictedMs"], _ = json.Marshal(float64(r.ElapsedUS) / 1000)
	next, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	if err := l.record(next); err != nil {
		return err
	}
	l.Submitting = ""
	if err := migration.SaveJournal(path, l); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(map[string]string{"phase": "Evicted", "tx": tx})
}
