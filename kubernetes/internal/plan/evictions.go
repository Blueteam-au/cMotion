package plan

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
)

var errEvictionDrift = errors.New("selected Pods, controllers or disruption budgets changed during eviction preview, repeat the inventory")

type evictionPreviewer interface {
	PreviewEviction(context.Context, string, string, string, string) error
}

func matchingBudgets(m meta, all []pdb) []Budget {
	var budgets []Budget
	for _, b := range all {
		if b.Metadata.Namespace != m.Namespace || !matches(b.Spec.Selector, m.Labels) {
			continue
		}
		current := b.Metadata.UID != "" && b.Metadata.DeletionTimestamp == "" &&
			b.Metadata.Generation == b.Status.ObservedGeneration
		budgets = append(budgets, Budget{ref("PodDisruptionBudget", b.Metadata), b.Status.DisruptionsAllowed, current})
	}
	slices.SortFunc(budgets, func(a, b Budget) int { return strings.Compare(a.Name, b.Name) })
	return budgets
}

// Dry runs use the live Eviction API. They consume no budget, so multiple
// successes are never evidence that a set of Pods can leave together.
func (i inventory) evictions(ctx context.Context, k reader, selected []pod, r *Report) error {
	api, ok := k.(evictionPreviewer)
	if !ok {
		return errors.New("eviction preview unavailable")
	}
	type snapshot struct {
		subject Identity
		pod     *pod
		budgets []Budget
	}
	before := map[string]snapshot{}
	for idx := range selected {
		p := &selected[idx]
		m := p.Metadata
		key := m.Namespace + "/" + m.Name
		if _, exists := before[key]; exists || m.UID == "" || m.ResourceVersion == "" || m.Namespace == "" || m.Name == "" {
			return errEvictionDrift
		}
		budgets := matchingBudgets(m, i.pdbs)
		for j, b := range budgets {
			if b.Name == "" || b.UID == "" || b.Version == "" || j > 0 && b.Name == budgets[j-1].Name {
				return errEvictionDrift
			}
		}
		before[key] = snapshot{ref("Pod", m), p, budgets}
	}
	seen := map[string]bool{}
	for idx := range r.Pods {
		row := &r.Pods[idx]
		key := row.Namespace + "/" + row.Name
		prev := before[key]
		if prev.pod == nil || prev.subject != row.Identity || seen[row.UID] {
			return errEvictionDrift
		}
		seen[row.UID] = true
		switch row.Strategy {
		case "retain-daemonset", "terminal", "retain-mirror":
			row.Eviction = "retained"
			continue
		}
		p := *prev.pod
		reason := ""
		if !migrating(p) || p.Metadata.DeletionTimestamp != "" || len(p.Metadata.Finalizers) > 0 || p.Status.Phase != "Running" ||
			!ready(p.Status.Conditions) || p.Spec.NodeName == i.To {
			row.Eviction = "ineligible"
			reason = "eviction preview requires a stable, running, ready source on a different worker"
		} else if err := api.PreviewEviction(ctx, row.Namespace, row.Name, row.UID, row.Version); err != nil {
			row.Eviction = "unconfirmed"
			reason = "eviction dry run unconfirmed, check disruption budgets, admission and pods/eviction access"
		} else {
			row.Eviction = "accepted"
		}
		if reason != "" {
			row.block(reason)
			r.Blockers = append(r.Blockers, key+" "+reason)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if len(seen) != len(before) {
		return errEvictionDrift
	}
	// Take a second scoped inventory. Require the same resource versions
	// for each source Pod and every budget affecting one of those Pods.
	if err := i.checkEvictionOwners(ctx, k, r); err != nil {
		return err
	}
	var pods []pod
	var budgets []pdb
	if err := list(ctx, k, i.AllNamespaces, "pods", &pods); err != nil {
		return err
	}
	if err := list(ctx, k, i.AllNamespaces, "poddisruptionbudgets.policy", &budgets); err != nil {
		return err
	}
	for _, p := range pods {
		if !i.inScope(p) {
			continue
		}
		m := p.Metadata
		key := m.Namespace + "/" + m.Name
		stored, exists := before[key]
		if !exists || stored.subject != ref("Pod", m) || stored.pod.Spec.NodeName != p.Spec.NodeName ||
			!slices.Equal(stored.budgets, matchingBudgets(m, budgets)) {
			return errEvictionDrift
		}
		delete(before, key)
	}
	if len(before) != 0 {
		return errEvictionDrift
	}
	r.EvictionsAudited = true
	r.Requirements = append(r.Requirements, "eviction dry runs reserve no budget, recheck each Pod and wait for budget recovery between real evictions")
	return nil
}

// A Deployment can gain a new ReplicaSet before any of its old Pods
// change. Pin its entire set of revisions, plus each selected Pod's
// owner chain. Ignore unrelated reconciliations in the same namespace.
func (i inventory) checkEvictionOwners(ctx context.Context, k reader, r *Report) error {
	type key struct{ kind, namespace, name string }
	expected := map[key]Identity{}
	add := func(id Identity) {
		expected[key{id.Kind, id.Namespace, id.Name}] = id
	}
	if r.Subject.Kind == "Deployment" || r.Subject.Kind == "StatefulSet" {
		add(r.Subject)
	}
	for _, row := range r.Pods {
		for _, id := range row.Owners {
			add(id)
		}
	}
	if len(expected) == 0 {
		return nil
	}
	deploymentRevision := func(m meta) bool {
		for _, o := range m.OwnerReferences {
			if o.Controller && o.Kind == "Deployment" {
				_, ok := expected[key{o.Kind, m.Namespace, o.Name}]
				return ok
			}
		}
		return false
	}
	needed := map[string]bool{}
	for _, id := range expected {
		if id.Name == "" || id.Namespace == "" || id.UID == "" || id.Version == "" {
			return errEvictionDrift
		}
		needed[id.Kind] = true
	}
	if needed["Deployment"] {
		needed["ReplicaSet"] = true
		for _, rs := range i.replicas {
			if deploymentRevision(rs.Metadata) {
				add(ref("ReplicaSet", rs.Metadata))
			}
		}
	}

	observed := map[key]Identity{}
	for _, kind := range []string{"Deployment", "ReplicaSet", "StatefulSet", "DaemonSet"} {
		if !needed[kind] {
			continue
		}
		var items []workload
		if err := list(ctx, k, i.AllNamespaces, strings.ToLower(kind)+"s.apps", &items); err != nil {
			return err
		}
		for _, item := range items {
			m := item.Metadata
			id := key{kind, m.Namespace, m.Name}
			if _, ok := expected[id]; !ok && !(kind == "ReplicaSet" && deploymentRevision(m)) {
				continue
			}
			if _, duplicate := observed[id]; duplicate || m.ResourceVersion == "" || m.UID == "" {
				return errEvictionDrift
			}
			observed[id] = ref(kind, m)
		}
	}
	if !maps.Equal(expected, observed) {
		return errEvictionDrift
	}
	return nil
}
