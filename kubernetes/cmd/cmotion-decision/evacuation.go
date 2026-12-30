package main

import (
	"encoding/json"
	"errors"
	"maps"
	"time"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

// A batch can only narrow the moves the lab already permits. The driver
// still has to qualify each workload, fence storage and request real
// eviction. A planner report on its own never authorizes execution.
type observation struct {
	ID, Namespace string
	Order         []string
	Inventory     plan.Report
}

type member struct {
	App, SourceUID, DestinationUID, Tx string
}

type evacuation struct {
	Retained                     map[string]string `json:",omitempty"`
	RuntimeAtMS                  int64             `json:",omitempty"`
	ID, From, FromUID, To, ToUID string
	Queue                        []member
	Completed                    int
	Next                         string
	Clear                        bool
	CheckEvictions               bool `json:",omitempty"`
	CheckWorkers                 bool `json:",omitempty"`
}

func (l *ledger) active() *evacuation {
	if len(l.Evacuations) == 0 {
		return nil
	}
	e := &l.Evacuations[len(l.Evacuations)-1]
	if e.Clear {
		return nil
	}
	return e
}

func (l *ledger) observe(req observation) (evacuation, error) {
	var current state
	var empty evacuation
	if json.Unmarshal(l.Current, &current) != nil || !l.Seen[current.Tx] ||
		(current.Phase != "Committed" && current.Phase != "RolledBack") ||
		l.Namespace == "" || req.Namespace != l.Namespace || current.Namespace != l.Namespace || !txID.MatchString(req.ID) {
		return empty, errors.New("missing ownership history or unresolved move")
	}
	r := req.Inventory
	node := r.Evacuation
	if r.Executable || r.Scope != "all namespaces" || node == nil || !node.WholeNode || !node.Cordoned ||
		node.Remaining == nil || r.Subject.Kind != "Node" || r.Destination.Kind != "Node" ||
		r.Subject.Name == "" || r.Destination.Name == "" || r.Subject.Name == r.Destination.Name ||
		r.Subject.UID == "" || r.Destination.UID == "" || r.Subject.UID == r.Destination.UID {
		return empty, errors.New("need a cordoned, complete two-worker inventory")
	}
	active := l.active()
	check := r.WorkerChecks
	if check != nil || active != nil && active.CheckWorkers {
		if len(check) != 1 || check[0].Source != r.Subject || !check[0].Matches() {
			return empty, errors.New("require a matching Linux observation for both workers")
		}
	}
	var e evacuation
	if active == nil {
		if len(req.Order) == 0 || len(req.Order) != len(l.Owners) {
			return empty, errors.New("expected all registered lab owners")
		}
		for _, prior := range l.Evacuations {
			if prior.ID == req.ID {
				return empty, errors.New("evacuation ID already consumed")
			}
		}
		e = evacuation{ID: req.ID, From: r.Subject.Name, FromUID: r.Subject.UID, To: r.Destination.Name, ToUID: r.Destination.UID}
		for _, app := range req.Order {
			e.Queue = append(e.Queue, member{App: app, SourceUID: l.Owners[app].Task.UID})
		}
	} else {
		e = *active
		if e.ID != req.ID || len(req.Order) != 0 || r.Subject.Name != e.From || r.Subject.UID != e.FromUID ||
			r.Destination.Name != e.To || r.Destination.UID != e.ToUID {
			return empty, errors.New("evacuation or worker identity changed")
		}
	}
	if sample := node.Runtime; sample != nil {
		if sample.ObservedAtMS <= e.RuntimeAtMS || !sample.Accounted(len(node.Remaining), len(node.Retained), time.Now()) ||
			(len(node.Remaining) == 0 && !sample.NoResidual) {
			return empty, errors.New("source runtime changed, stale observation or clearance unproven")
		}
		if err := e.pinRetained(r); err != nil {
			return empty, err
		}
		e.RuntimeAtMS = sample.ObservedAtMS
	} else if e.RuntimeAtMS != 0 {
		return empty, errors.New("missing source runtime inventory for this evacuation")
	}
	e.CheckWorkers = check != nil
	e.CheckEvictions = e.CheckEvictions || r.EvictionsAudited
	if err := e.validate(l, r); err != nil {
		return empty, err
	}
	e.Clear = e.Completed == len(e.Queue)
	e.Next = ""
	if !e.Clear {
		e.Next = e.Queue[e.Completed].App
	}
	if err := l.requestBatch(e); err != nil {
		return empty, err
	}
	if active == nil {
		l.Evacuations = append(l.Evacuations, e)
	} else {
		*active = e
	}
	return e, nil
}

// Runtime counts alone cannot distinguish a retained DaemonSet replacement
// from the original driver. Pin both the Pod and its controlling UID.
func (e *evacuation) pinRetained(r plan.Report) error {
	observed, ok := r.RetainedControllers(e.From, e.FromUID)
	if !ok || e.RuntimeAtMS != 0 && !maps.Equal(e.Retained, observed) {
		return errors.New("retained controller or Pod changed during evacuation")
	}
	e.Retained = observed
	return nil
}

func (e evacuation) validate(l *ledger, r plan.Report) error {
	if len(e.Queue) != len(l.Owners) || e.Completed < 0 || e.Completed > len(e.Queue) ||
		len(r.Evacuation.Remaining) != len(e.Queue)-e.Completed || r.Evacuation.InventoryClear != (e.Completed == len(e.Queue)) {
		return errors.New("evacuation membership changed or clearance unproven")
	}
	if e.CheckEvictions != r.EvictionsAudited {
		return errors.New("missing eviction dry runs for this evacuation")
	}
	if !coherentDriverChecks(r) {
		return errors.New("incomplete or inconsistent CSI driver observations")
	}
	if err := e.auditMounts(l, r); err != nil {
		return err
	}
	if err := e.auditRoutes(l, r); err != nil {
		return err
	}
	if err := e.storage(l, r.Evacuation.Storage); err != nil {
		return err
	}
	if !r.FitsVisibleRequests(len(e.Queue) - e.Completed) {
		return errors.New("insufficient or unverified evacuation capacity")
	}
	remaining := map[string]plan.Identity{}
	for _, p := range r.Evacuation.Remaining {
		if p.Kind != "Pod" || p.Namespace != "motion-runtime" || p.UID == "" || remaining[p.UID].UID != "" {
			return errors.New("unknown or duplicate Pod in evacuation")
		}
		remaining[p.UID] = p
	}
	rows := map[string]plan.PodPlan{}
	for _, p := range r.Pods {
		if p.UID == "" || rows[p.UID].UID != "" {
			return errors.New("ambiguous Pod inventory")
		}
		if remaining[p.UID].UID == "" && (len(p.Blockers) != 0 || p.Strategy != "retain-daemonset" && p.Strategy != "terminal") {
			return errors.New("unaccounted Pod on the evacuation source")
		}
		expected := ""
		if e.CheckEvictions {
			expected = "accepted"
			if remaining[p.UID].UID == "" {
				expected = "retained"
			}
		}
		if p.Eviction != expected {
			return errors.New("missing or unconfirmed eviction dry run")
		}
		rows[p.UID] = p
	}
	seen := map[string]bool{}
	for index, m := range e.Queue {
		o, ok := l.Owners[m.App]
		if !ok || m.SourceUID == "" || seen[m.App] {
			return errors.New("unregistered or repeated evacuation owner")
		}
		seen[m.App] = true
		if !o.Placement.matchesQueue(e, r.PlacementAudited) {
			return errors.New("missing placement audit or changed worker identity")
		}
		if index < e.Completed {
			if !l.Seen[m.Tx] || m.DestinationUID != o.Task.UID || o.Task.Node != e.To {
				return errors.New("committed evacuation owner changed")
			}
			continue
		}
		p, ok := rows[m.SourceUID]
		if !ok || p.Identity != remaining[m.SourceUID] || p.From != e.From || p.FromUID != e.FromUID ||
			p.QoSClass == "" || p.QoSClass != o.Task.QoS ||
			p.UID != o.Task.UID || p.Name != o.Task.Name || o.Task.Node != e.From || m.Tx != "" || m.DestinationUID != "" {
			return errors.New("queued source identity changed")
		}
		delete(remaining, m.SourceUID)
		// All pending UIDs have a recorded owner. Only an original
		// lab pin may be replaced, after checking every other constraint.
		if p.NodeFit != plan.SourceHostname || !o.Placement.matchesRow(p.Placement) {
			return errors.New("destination constraints or recorded placement pin changed")
		}
		if !o.matchesMounts(p) {
			return errors.New("queued volume mount or binding changed")
		}
		if !o.matchesInputs(p) {
			return errors.New("mounted configuration changed")
		}
		if !o.matchesStorage(p, e.To) {
			return errors.New("volume binding, storage path, consumer or driver changed")
		}
		if !o.controls(p) {
			return errors.New("controller, budget, revision or ordinal changed")
		}
		if o.Kind == "Pod" {
			if len(p.Budgets) != 0 {
				return errors.New("standalone retirement is budget protected")
			}
		} else if len(p.Budgets) != 1 || !p.Budgets[0].Current || p.Budgets[0].UID == "" || p.Budgets[0].DisruptionsAllowed < 1 {
			return errors.New("controller disruption budget stale, missing or exhausted")
		}
	}
	return nil
}

// Only a previously verified, still-pending member may account for a
// source attachment. A missing, unmatched or stale Kubernetes observation
// stops this queue. Provider fencing during the move remains mandatory.
func (e evacuation) storage(l *ledger, status *plan.NodeStorage) error {
	if status == nil || status.Attachments == nil || status.Unmatched != 0 ||
		status.ReportedAttached != len(status.Attachments) || status.ReportedInUse != len(status.Attachments) ||
		status.NoReportedVolumes != (len(status.Attachments) == 0) {
		return errors.New("incomplete or unmatched source storage inventory")
	}
	expected := map[string]owner{}
	for _, m := range e.Queue[e.Completed:] {
		o := l.Owners[m.App]
		if o.Storage != "csi" && o.Publication == nil {
			continue
		}
		p := o.Publication
		if p == nil || o.Storage != "csi" || o.Task.Node != e.From || p.Published(p.Binding, e.From, e.To, m.SourceUID) != nil {
			return errors.New("invalid source publication in ownership journal")
		}
		id := p.Attachments[0].UID
		if _, exists := expected[id]; exists {
			return errors.New("shared source attachment")
		}
		expected[id] = o
	}
	for _, observed := range status.Attachments {
		o, ok := expected[observed.UID]
		if !ok || !observed.Healthy || !observed.Attached || !observed.InUse || observed.Kind != "VolumeAttachment" ||
			observed.Driver != o.Publication.Binding.Driver || observed.VolumeUID != o.Publication.Binding.VolumeUID ||
			observed.ConsumerUID != o.Task.UID {
			return errors.New("source storage differs from verified owner")
		}
		delete(expected, observed.UID)
	}
	if len(expected) != 0 {
		return errors.New("missing known source attachment")
	}
	return nil
}

// Advance in the same durable replacement as the owner record. A crash
// cannot leave a committed move behind an unadvanced queue position.
func (e *evacuation) advance(n state) error {
	if e.Completed < 0 || e.Completed >= len(e.Queue) {
		return errors.New("final cordoned inventory required")
	}
	m := &e.Queue[e.Completed]
	if m.App != n.App || m.SourceUID != n.Source.UID || e.From != n.Source.Node || n.Target != e.To {
		return errors.New("move outside evacuation order")
	}
	if n.Phase == "Preparing" {
		if e.Next != n.App {
			return errors.New("fresh cordoned inventory required")
		}
		e.Next = ""
	}
	if n.Phase == "Committed" {
		m.Tx, m.DestinationUID = n.Tx, n.Destination.UID
		e.Completed++
	}
	return nil
}
