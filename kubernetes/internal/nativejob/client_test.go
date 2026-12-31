package nativejob

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/Blueteam-au/cMotion/kubernetes/internal/kube"
	"github.com/Blueteam-au/cMotion/kubernetes/internal/plan"
)

func identity(i int) string { return fmt.Sprintf("7b625ed7-f4cc-46b9-a836-%012d", i) }
func example() Object {
	source := Ref{"source", identity(1)}
	return Object{APIVersion: Version, Kind: Kind, Metadata: kube.Metadata{Name: "native-" + strings.Repeat("a", 32), UID: identity(2), Generation: 1, Version: "134", Namespace: Namespace},
		Spec: Spec{Action: "Move", NamespaceUID: identity(3), RuntimeClassUID: identity(4), Subject: Subject{"Pod", source},
			Source: Ref{"worker-a", identity(5)}, Destination: Ref{"worker-b", identity(6)}, Members: []Member{{Ref: source}}}}
}
func committed() Status {
	return Status{Generation: 1, Phase: "Committed", Completed: 1, Verified: true, Moves: []Result{{identity(1), identity(7), 50, 1200}}}
}

func TestImmutableScope(t *testing.T) {
	j := example()
	if !j.Valid() || !committed().Valid(j.Spec) {
		t.Fatal("invalid fixture")
	}
	for i, mutate := range []func(*Object){
		func(o *Object) { o.Spec.IncludeVolumes = true },
		func(o *Object) { o.Spec.Members[0].VolumeUID = identity(8) },
		func(o *Object) { o.Spec.Destination.UID = o.Spec.Source.UID },
		func(o *Object) { o.Spec.Members = append(o.Spec.Members, o.Spec.Members[0]) },
		func(o *Object) { o.Spec.Members[0].UID = o.Spec.Destination.UID },
		func(o *Object) { o.Spec.Subject.Name = "different" },
		func(o *Object) { o.Spec.Destination.Name = "worker-c" },
		func(o *Object) { o.Spec.Action = "Evacuate" },
		func(o *Object) { o.Metadata.Generation = 2 },
		func(o *Object) { o.Metadata.Name += "-copied" },
		func(o *Object) { o.Metadata.Version = "" },
		func(o *Object) { o.Metadata.Namespace = "default" },
	} {
		current := example()
		mutate(&current)
		if current.Valid() || current.Same(j) {
			t.Fatal(i)
		}
	}
	for i, mutate := range []func(*Status){
		func(s *Status) { s.Verified = false }, func(s *Status) { s.Clear = true },
		func(s *Status) { s.Phase = "Running" }, func(s *Status) { s.Completed = 0 },
		func(s *Status) { s.Moves[0].SourceUID = identity(3) },
		func(s *Status) { s.Moves[0].DestinationUID = identity(1) },
		func(s *Status) { s.Moves[0].DurationMillis = 49 },
	} {
		s := committed()
		mutate(&s)
		if s.Valid(j.Spec) {
			t.Fatal(i)
		}
	}
}

type api func(any, any, ...string) error

func (f api) Resource(_ context.Context, in, out any, args ...string) error {
	return f(in, out, args...)
}

func TestConditionalPublication(t *testing.T) {
	for _, mode := range []string{"normal", "lost", "foreign", "stale", "wrong"} {
		t.Run(mode, func(t *testing.T) {
			j := example()
			j.Status = &Status{Generation: 1, Phase: "Running"}
			s := committed()
			next := j
			next.Metadata.Version = "139"
			next.Status = &s
			calls := 0
			k := api(func(in, out any, args ...string) error {
				calls++
				if calls == 1 {
					var ops []struct {
						Op, Path string
						Value    json.RawMessage
					}
					if in != nil || !reflect.DeepEqual(args[:6], []string{"patch", Resource, j.Metadata.Name, "--subresource=status", "--type=json", "-p"}) ||
						json.Unmarshal([]byte(args[6]), &ops) != nil || len(ops) != 3 || ops[0].Op != "test" || ops[0].Path != "/metadata/uid" ||
						string(ops[0].Value) != fmt.Sprintf("%q", j.Metadata.UID) || ops[1].Op != "test" || ops[1].Path != "/metadata/resourceVersion" ||
						string(ops[1].Value) != `"134"` || ops[2].Path != "/status" || ops[2].Op != "add" {
						t.Fatal("missing CAS")
					}
					if mode != "normal" {
						return errors.New("lost response")
					}
				} else if calls > 2 || !reflect.DeepEqual(args, []string{"get", Resource, j.Metadata.Name}) {
					t.Fatal(args)
				}
				row := next
				switch mode {
				case "foreign":
					row.Metadata.UID = identity(12)
				case "stale":
					row.Metadata.Version = j.Metadata.Version
				case "wrong":
					row.Status = j.Status
				}
				*out.(*Object) = row
				return nil
			})
			updated, err := Publish(t.Context(), k, j, s)
			if (err == nil) != (mode == "normal" || mode == "lost") {
				t.Fatal(err)
			}
			if err == nil && (!updated.Same(j) || !reflect.DeepEqual(updated.Status, &s)) {
				t.Fatal(updated)
			}
			if _, err := Publish(t.Context(), k, next, *j.Status); err == nil {
				t.Fatal("regressed terminal state")
			}
		})
	}
}

func TestLostSubmissionDoesNotRetry(t *testing.T) {
	j := example()
	calls := 0
	var log bytes.Buffer
	k := api(func(in, out any, args ...string) error {
		calls++
		if calls != 1 || args[0] != "create" || !strings.Contains(log.String(), j.Metadata.Name) {
			t.Fatal("create was not recoverable")
		}
		return errors.New("ambiguous")
	})
	if submit(t.Context(), k, j, false, io.Discard, &log) == nil || calls != 1 {
		t.Fatal("accepted ambiguous submission")
	}
}

func TestProjection(t *testing.T) {
	j := example()
	id := func(kind string, r Ref) plan.Identity {
		return plan.Identity{Kind: kind, Name: r.Name, UID: r.UID, Namespace: Namespace}
	}
	p := plan.PodPlan{Identity: id("Pod", j.Spec.Members[0].Ref), From: j.Spec.Source.Name, FromUID: j.Spec.Source.UID, Containers: []plan.ContainerPlan{{Ready: true}}}
	r := plan.Report{Subject: p.Identity, Scope: Namespace, Destination: id("Node", j.Spec.Destination), Pods: []plan.PodPlan{p}}
	read := func(include bool) (Spec, error) {
		return project(r, j.Spec.NamespaceUID, j.Spec.RuntimeClassUID, VolumeOptions{Include: include}, nil)
	}
	if s, err := read(false); err != nil || !s.Equal(j.Spec) {
		t.Fatal(err)
	}
	if _, err := read(true); err == nil {
		t.Fatal("unbound volume intent")
	}
	r.Subject = id("StatefulSet", Ref{"db", identity(8)})
	p.Owners = []plan.Identity{r.Subject}
	p.Budgets = []plan.Budget{{Identity: id("PodDisruptionBudget", Ref{"budget", identity(13)}), Current: true, DisruptionsAllowed: 1}}
	attach := false
	p.Volumes = []plan.VolumePlan{{Claim: id("PersistentVolumeClaim", Ref{"data", identity(9)}), Volume: id("PersistentVolume", Ref{"pv", identity(10)}),
		Driver: "nfs.csi.k8s.io", Strategy: "unpublish-republish", Blockers: []string{plan.ReleaseFence}, PathAudit: &plan.PathAudit{Family: "nfs"}, AttachRequired: &attach, AliasesAudited: true, ClaimState: &plan.ClaimState{RequestedBytes: 1, ReportedBytes: 1, VolumeBytes: 1,
			AccessModesMatch: true, ConditionsClear: true, ResizeClear: true, ModificationClear: true, Attributes: "none", Health: "unreported"}}}
	r.Pods[0] = p
	if _, err := read(false); err == nil {
		t.Fatal("implicit volume move")
	}
	if s, err := read(true); err != nil || s.Members[0].ClaimUID != identity(9) || s.Members[0].VolumeUID != identity(10) {
		t.Fatal(err)
	}
	p.Volumes[0].ClaimState.ResizeClear = false
	if _, err := read(true); err == nil {
		t.Fatal("pending resize")
	}
	p.Volumes[0].ClaimState.ResizeClear = true
	p.Budgets[0].DisruptionsAllowed = 0
	if _, err := read(true); err == nil {
		t.Fatal("exhausted budget")
	}
	p.Budgets[0].DisruptionsAllowed = 1
	attach = true
	if _, err := read(true); err == nil {
		t.Fatal("unsafe attach")
	}
	attach = false
	r.Scope = "all namespaces"
	r.Subject = id("Node", j.Spec.Source)
	r.Evacuation = &plan.Evacuation{WholeNode: true, Cordoned: true, Remaining: []plan.Identity{p.Identity}}
	if s, err := read(true); err != nil || s.Action != "Evacuate" {
		t.Fatal(err)
	}
	r.Evacuation.Remaining = append(r.Evacuation.Remaining, id("Pod", Ref{"other", identity(11)}))
	if _, err := read(true); err == nil {
		t.Fatal("missing member")
	}
}

func TestLocalIntentNeedsTwoDistinctPairs(t *testing.T) {
	s := example().Spec
	s.IncludeVolumes = true
	p := &s.Members[0]
	p.ClaimUID, p.VolumeUID = identity(10), identity(11)
	if s.Valid() {
		t.Fatal("standalone reuse without a replica")
	}
	p.TargetClaimUID = identity(12)
	if s.Valid() {
		t.Fatal("missing destination PV")
	}
	p.TargetVolumeUID = identity(13)
	if !s.Valid() || !s.Local() {
		t.Fatal("disjoint pair refused")
	}
	for _, uid := range []string{p.UID, p.ClaimUID, p.VolumeUID, p.TargetClaimUID, s.Source.UID, s.NamespaceUID, s.RuntimeClassUID} {
		p.TargetVolumeUID = uid
		if s.Valid() {
			t.Fatal("reused binding", uid)
		}
	}
	p.TargetVolumeUID = identity(13)
	s.Subject = Subject{"StatefulSet", Ref{"db", identity(14)}}
	if s.Valid() {
		t.Fatal("unsafe controller replica")
	}
}

func TestRetainedClaimNeedsTwoVersionsAndNoStandby(t *testing.T) {
	s := example().Spec
	s.IncludeVolumes = true
	p := &s.Members[0]
	p.ClaimUID, p.VolumeUID = identity(10), identity(11)
	p.RetainedClaimVersion, p.RetainedVolumeVersion = "unchanged", "other-1"
	if !s.Valid() || !s.Local() || !s.RetainsLocalClaim() {
		t.Fatal("explicit retained local claim refused")
	}
	original := *p
	for i, invalid := range []func(*Member){
		func(p *Member) { p.ClaimUID = "" },
		func(p *Member) { p.VolumeUID = "" },
		func(p *Member) { p.RetainedClaimVersion = "" },
		func(p *Member) { p.RetainedVolumeVersion = "" },
		func(p *Member) { p.RetainedVolumeVersion = " " },
		func(p *Member) { p.RetainedClaimVersion = strings.Repeat("1", 129) },
		func(p *Member) { p.TargetClaimUID = identity(15); p.TargetVolumeUID = identity(16) },
	} {
		*p = original
		invalid(p)
		if s.Valid() {
			t.Fatal("unsafe intent", i)
		}
	}
	*p = original
	s.Subject = Subject{"StatefulSet", Ref{"db", identity(15)}}
	if s.Valid() {
		t.Fatal("controller retained claim not qualified")
	}
	s.Subject = Subject{"Node", s.Source}
	s.Action = "Evacuate"
	if !s.Valid() {
		t.Fatal("worker request refused")
	}
	s.IncludeVolumes = false
	if s.Valid() {
		t.Fatal("silent storage mutation")
	}
}

func TestRetainedProjectionBindsOnlyExplicitVersions(t *testing.T) {
	s := example().Spec
	p := plan.PodPlan{Identity: plan.Identity{Kind: "Pod", Namespace: Namespace, Name: s.Subject.Name, UID: s.Subject.UID},
		From: s.Source.Name, FromUID: s.Source.UID, Containers: []plan.ContainerPlan{{Ready: true}}}
	v := plan.VolumePlan{Claim: plan.Identity{Kind: "PersistentVolumeClaim", Name: "cmotion-catalog", Namespace: Namespace, UID: identity(9), Version: "opaque-A"},
		Volume:   plan.Identity{Kind: "PersistentVolume", Name: "cmotion-catalog", UID: identity(10), Version: "opaque-B"},
		Strategy: "local-replication", Blockers: []string{plan.LocalFence}, PathAudit: &plan.PathAudit{Family: "local"}, AliasesAudited: true,
		ClaimState: &plan.ClaimState{RequestedBytes: 1, ReportedBytes: 1, VolumeBytes: 1, AccessModesMatch: true, ConditionsClear: true, ResizeClear: true, ModificationClear: true, Attributes: "none", Health: "unreported"}}
	p.Volumes = []plan.VolumePlan{v}
	r := plan.Report{Scope: Namespace, Subject: p.Identity, Destination: plan.Identity{Kind: "Node", Name: s.Destination.Name, UID: s.Destination.UID}, Pods: []plan.PodPlan{p}}
	both := VolumeOptions{Include: true, RetainLocalClaim: true}
	bindings := &[2]plan.VolumePlan{v, v}
	current, err := project(r, s.NamespaceUID, s.RuntimeClassUID, both, bindings)
	if err != nil || current.Members[0].RetainedClaimVersion != "opaque-A" || current.Members[0].RetainedVolumeVersion != "opaque-B" {
		t.Fatal("wrong projection", err)
	}
	for _, options := range []VolumeOptions{{Include: true}, {RetainLocalClaim: true}, {}} {
		if _, err := project(r, s.NamespaceUID, s.RuntimeClassUID, options, bindings); err == nil {
			t.Fatal("implicit retention")
		}
	}
	bindings[1].Volume.Version = "new"
	if _, err := project(r, s.NamespaceUID, s.RuntimeClassUID, both, bindings); err == nil {
		t.Fatal("inconsistent versions")
	}
	bindings[0].Volume.Version = "new"
	r.Pods[0].Volumes[0].Volume.Version = "new"
	updated, err := project(r, s.NamespaceUID, s.RuntimeClassUID, both, bindings)
	if err != nil || updated.Equal(current) {
		t.Fatal("reused an earlier intent", err)
	}
}
