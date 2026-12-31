package nativejob

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/localproof"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

type Client interface {
	Resource(context.Context, any, any, ...string) error
}

var errScope = errors.New("native lab requires an enrolled namespace, matching workers, exact Pod membership and explicit inclusion of any qualified volume")

type labResource struct {
	Metadata struct {
		kube.Metadata
		Annotations map[string]string `json:"annotations"`
	} `json:"metadata"`
	Handler string `json:"handler"`
}

func environment(ctx context.Context, k Client) (string, string, error) {
	var ns, rc labResource
	if k.Resource(ctx, nil, &ns, "get", "namespace", Namespace) != nil || ns.Metadata.Name != Namespace ||
		ns.Metadata.Annotations[Marker] != "isolated-v1" || !id.MatchString(ns.Metadata.UID) || ns.Metadata.Deleted != nil ||
		k.Resource(ctx, nil, &rc, "get", "runtimeclass.node.k8s.io", "cmotion") != nil ||
		rc.Metadata.Name != "cmotion" || rc.Metadata.Deleted != nil || !id.MatchString(rc.Metadata.UID) || rc.Handler != "cmotion" {
		return "", "", errScope
	}
	return ns.Metadata.UID, rc.Metadata.UID, nil
}

func ref(i plan.Identity) Ref { return Ref{i.Name, i.UID} }

// Project only the identity of the requested set. The planner lists
// blockers independently. No planner result authorizes a transaction.
func project(r plan.Report, ns, rc string, options VolumeOptions, replica *[2]plan.VolumePlan) (Spec, error) {
	include := options.Include
	var empty Spec
	s := Spec{Action: "Move", NamespaceUID: ns, RuntimeClassUID: rc, Subject: Subject{r.Subject.Kind, ref(r.Subject)},
		Destination: ref(r.Destination), IncludeVolumes: include}
	if r.Executable || r.Destination.Kind != "Node" || len(r.Pods) == 0 {
		return empty, errScope
	}
	remaining := map[string]bool{}
	node := s.Subject.Kind == "Node"
	if node {
		e := r.Evacuation
		if r.Scope != "all namespaces" || e == nil || !e.WholeNode || !e.Cordoned || len(e.Remaining) == 0 || len(e.Terminal) > 0 {
			return empty, errScope
		}
		s.Action, s.Source = "Evacuate", s.Subject.Ref
		for _, member := range e.Remaining {
			if remaining[member.UID] || member.Namespace != Namespace || member.Kind != "Pod" {
				return empty, errScope
			}
			remaining[member.UID] = true
		}
	} else if r.Scope != Namespace || r.Subject.Namespace != Namespace || len(r.Pods) != 1 || r.Evacuation != nil {
		return empty, errScope
	}
	for _, p := range r.Pods {
		if node && !remaining[p.UID] {
			if p.Strategy != "retain-daemonset" || len(p.Blockers) > 0 || !slices.Contains(r.Evacuation.Retained, p.Identity) {
				return empty, errScope
			}
			continue
		}
		if p.Namespace != Namespace || p.Kind != "Pod" || len(p.Containers) == 0 || len(p.Containers) > 2 {
			return empty, errScope
		}
		for _, c := range p.Containers {
			if !c.Ready || c.Restarts != 0 {
				return empty, errScope
			}
		}
		from := Ref{p.From, p.FromUID}
		if !node {
			s.Source = from
		}
		if from != s.Source {
			return empty, errScope
		}
		owner := Subject{"Pod", ref(p.Identity)}
		if len(p.Owners) > 0 {
			last := p.Owners[len(p.Owners)-1]
			owner = Subject{last.Kind, ref(last)}
			if last.Namespace != Namespace || owner.Kind != "Deployment" && owner.Kind != "StatefulSet" {
				return empty, errScope
			}
		}
		if owner.Kind == "Pod" && len(p.Budgets) != 0 || owner.Kind != "Pod" && (len(p.Budgets) != 1 ||
			!p.Budgets[0].Current || p.Budgets[0].DisruptionsAllowed < 1 || !id.MatchString(p.Budgets[0].UID)) {
			return empty, errScope
		}
		if !node && owner != s.Subject {
			return empty, errScope
		}
		m := Member{Ref: ref(p.Identity)}
		if len(p.Volumes) != 0 {
			if !include || len(p.Volumes) != 1 {
				return empty, errScope
			}
			v := p.Volumes[0]
			if !v.AliasesAudited || len(v.Aliases)+len(v.OtherConsumers) > 0 || !v.ClaimState.Settled() {
				return empty, errScope
			}
			switch owner.Kind {
			case "StatefulSet":
				if !shared(v) {
					disk, ok := attachedDisk(v, from.Name, s.Destination.Name)
					if !ok {
						return empty, errScope
					}
					m.Disk = disk
				}
			case "Pod":
				if len(v.Attachments) > 0 || v.PathAudit == nil || v.PathAudit.Unresolved != 0 || len(v.PathAudit.InlinePods) > 0 ||
					replica == nil || v.Strategy != "local-replication" || !slices.Equal(v.Blockers, []string{plan.LocalFence}) ||
					replica[0].Claim != v.Claim || replica[0].Volume != v.Volume || replica[0].ClaimState == nil ||
					*replica[0].ClaimState != *v.ClaimState {
					return empty, errScope
				}
				if options.RetainLocalClaim {
					if replica[0].Claim != replica[1].Claim || replica[0].Volume != replica[1].Volume ||
						replica[0].Claim.Name != localproof.Catalog || replica[0].Volume.Name != localproof.Catalog {
						return empty, errScope
					}
					m.RetainedClaimVersion, m.RetainedVolumeVersion = v.Claim.Version, v.Volume.Version
				} else {
					m.TargetClaimUID, m.TargetVolumeUID = replica[1].Claim.UID, replica[1].Volume.UID
				}
			default:
				return empty, errScope
			}
			m.ClaimUID, m.VolumeUID = v.Claim.UID, v.Volume.UID
		}
		s.Members = append(s.Members, m)
		delete(remaining, p.UID)
	}
	slices.SortFunc(s.Members, func(a, b Member) int { return strings.Compare(a.Name, b.Name) })
	if len(remaining) != 0 || !s.Valid() || s.RetainsLocalClaim() != options.RetainLocalClaim {
		return empty, errScope
	}
	return s, nil
}

func prepare(ctx context.Context, k Client, resource, to string, options VolumeOptions) (Spec, error) {
	include := options.Include
	opts := plan.Options{Resource: resource, To: to, Namespace: Namespace, AuditVolumes: include, AuditRoutes: true}
	if strings.HasPrefix(resource, "node/") {
		opts.AllNamespaces = true
		opts.Namespace = ""
		opts.AuditVolumes = true
	}
	if !Worker(to) || opts.Validate() != nil {
		return Spec{}, errScope
	}
	ns, rc, err := environment(ctx, k)
	if err != nil {
		return Spec{}, err
	}
	r, err := plan.Inspect(ctx, k, opts)
	if err != nil {
		return Spec{}, err
	}
	for _, p := range r.Pods {
		if include && len(p.Volumes) == 1 && p.Volumes[0].Strategy == "local-replication" {
			replica, _, err := localPair(ctx, k, Ref{p.From, p.FromUID}, ref(r.Destination), p.UID, options.RetainLocalClaim)
			if err != nil {
				return Spec{}, err
			}
			return project(r, ns, rc, options, &replica)
		}
	}
	return project(r, ns, rc, options, nil)
}

func (j Object) Recheck(ctx context.Context, k Client) error {
	if !j.Valid() {
		return errScope
	}
	s := j.Spec
	current, err := prepare(ctx, k, strings.ToLower(s.Subject.Kind)+"/"+s.Subject.Name, s.Destination.Name, VolumeOptions{Include: s.IncludeVolumes, RetainLocalClaim: s.RetainsLocalClaim()})
	if err != nil || !current.Equal(s) || j.checkWorkers(ctx, k) != nil {
		return errScope
	}
	return nil
}
