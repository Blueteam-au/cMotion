package plan

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type evictionCluster struct {
	cluster
	dry func(string, string, string, string) error
}

func (c evictionCluster) PreviewEviction(_ context.Context, ns, name, uid, rv string) error {
	return c.dry(ns, name, uid, rv)
}

func TestEvictionIsOptInAndPinned(t *testing.T) {
	for _, mode := range []string{"off", "accept", "error", "missing budget version", "missing budget UID", "exhausted", "replaced", "stale", "pdb", "removed", "finalizer", "deleting"} {
		t.Run(mode, func(t *testing.T) {
			c := base()
			const budgets = "poddisruptionbudgets.policy"
			c[budgets] = `{"items":[{"metadata":{"namespace":"app","name":"budget","uid":"pdb","resourceVersion":"8","generation":1},"spec":{"selector":{"matchLabels":{"app":"db"}}},"status":{"observedGeneration":1,"disruptionsAllowed":1}}]}`
			switch mode {
			case "missing budget version":
				c[budgets] = strings.Replace(c[budgets], `"resourceVersion":"8"`, `"resourceVersion":""`, 1)
			case "missing budget UID":
				c[budgets] = strings.Replace(c[budgets], `"uid":"pdb"`, `"uid":""`, 1)
			case "exhausted":
				c[budgets] = strings.Replace(c[budgets], `"disruptionsAllowed":1`, `"disruptionsAllowed":0`, 1)
			}
			if mode == "finalizer" || mode == "deleting" {
				field := `"finalizers":["preserve"],`
				if mode == "deleting" {
					field = `"deletionTimestamp":"now",`
				}
				c["pods"] = strings.Replace(c["pods"], `"uid":`, field+`"uid":`, 1)
			}
			calls := 0
			k := evictionCluster{c, func(ns, name, uid, version string) error {
				calls++
				if ns != "app" || name != "db-0" || uid != "pod" || version != "4" {
					t.Fatal(ns, name, uid, version)
				}
				switch mode {
				case "error":
					return errors.New("sensitive admission message")
				case "replaced":
					c["pods"] = strings.Replace(c["pods"], `"uid":"pod"`, `"uid":"replacement"`, 1)
				case "stale":
					c["pods"] = strings.Replace(c["pods"], `"resourceVersion":"4"`, `"resourceVersion":"5"`, 1)
				case "pdb":
					c[budgets] = strings.Replace(c[budgets], `"disruptionsAllowed":1`, `"disruptionsAllowed":0`, 1)
				case "removed":
					c[budgets] = `{"items":[]}`
				}
				return nil
			}}
			o := Options{Resource: "pod/db-0", Namespace: "app", To: "b", AuditEvictions: mode != "off"}
			r, err := Inspect(context.Background(), k, o)
			switch mode {
			case "missing budget version", "missing budget UID":
				if !errors.Is(err, errEvictionDrift) || calls != 0 {
					t.Fatal("incomplete budget identity", calls, err)
				}
				return
			case "exhausted":
				if err != nil || calls != 1 || r.Pods[0].Eviction != "accepted" || len(r.Pods[0].Blockers) == 0 {
					t.Fatal("preview masked a static budget blocker", calls, err)
				}
				return
			case "replaced", "stale", "pdb", "removed":
				if err == nil || !strings.Contains(err.Error(), "during eviction preview") || calls != 1 {
					t.Fatal("stale preview", calls, err)
				}
				return
			}
			if err != nil || r.Executable || r.EvictionsAudited != o.AuditEvictions || len(r.Pods) != 1 {
				t.Fatal(err)
			}
			want := map[string]string{"off": "", "accept": "accepted", "error": "unconfirmed", "finalizer": "ineligible", "deleting": "ineligible"}
			if r.Pods[0].Eviction != want[mode] || calls > 1 || (calls == 1) != (mode == "accept" || mode == "error") {
				t.Fatal(calls, r.Pods[0])
			}
			if mode == "error" && (len(r.Blockers) == 0 || strings.Contains(strings.Join(r.Blockers, " "), "sensitive")) {
				t.Fatal(r.Blockers)
			}
		})
	}
}

func TestEvictionAuditsOnlyMovingIdentitiesAndRechecksNodeMembership(t *testing.T) {
	c := base()
	original := strings.TrimSuffix(c["pods"], "]}")
	terminal := `,{"metadata":{"namespace":"app","uid":"done","name":"done","resourceVersion":"12"},"spec":{"nodeName":"a"},"status":{"phase":"Succeeded"}}`
	mirror := `,{"metadata":{"namespace":"app","uid":"mirror","name":"static","resourceVersion":"3","annotations":{"kubernetes.io/config.mirror":"abc"}},"spec":{"nodeName":"a"}}`
	c["pods"] = original + terminal + mirror + "]}"
	calls := 0
	k := evictionCluster{c, func(ns, name, uid, version string) error {
		if uid != "pod" {
			t.Fatal("tested retained task")
		}
		calls++
		if calls == 2 {
			c["pods"] = original + terminal + "]}"
		}
		return nil
	}}
	o := Options{Resource: "node/a", Namespace: "app", To: "b", AuditEvictions: true}
	r, err := Inspect(context.Background(), k, o)
	if err != nil || calls != 1 || len(r.Pods) != 3 {
		t.Fatal(err)
	}
	for _, p := range r.Pods {
		if p.UID == "pod" && p.Eviction != "accepted" || p.UID != "pod" && p.Eviction != "retained" {
			t.Fatal(p)
		}
	}
	if _, err := Inspect(context.Background(), k, o); err == nil || calls != 2 {
		t.Fatal("membership drift ignored")
	}
}

func TestPreviewDetectsNewRevisionsAndOwnerReplacements(t *testing.T) {
	for _, mode := range []string{"unrelated", "new revision", "replaced deployment", "changed replica"} {
		t.Run(mode, func(t *testing.T) {
			c := base()
			c["pods"] = strings.Replace(c["pods"], `"labels":`, `"ownerReferences":[{"kind":"ReplicaSet","apiVersion":"apps/v1","name":"rs","uid":"rs1","controller":true}],"labels":`, 1)
			c["replicasets.apps"] = `{"items":[{"metadata":{"namespace":"app","name":"rs","uid":"rs1","resourceVersion":"5","ownerReferences":[{"kind":"Deployment","apiVersion":"apps/v1","name":"web","uid":"d1","controller":true}]}}]}`
			c["deployments.apps"] = `{"items":[{"metadata":{"namespace":"app","name":"web","uid":"d1","resourceVersion":"6"}}]}`
			k := evictionCluster{c, func(_, _, _, _ string) error {
				rs := c["replicasets.apps"]
				switch mode {
				case "replaced deployment":
					c["deployments.apps"] = strings.Replace(c["deployments.apps"], "d1", "d2", 1)
				case "changed replica":
					c["replicasets.apps"] = strings.Replace(rs, `"5"`, `"6"`, 1)
				default:
					extra := strings.NewReplacer(`"rs"`, `"other"`, `"rs1"`, `"other1"`).Replace(strings.TrimSuffix(strings.TrimPrefix(rs, `{"items":[`), "]}"))
					if mode == "unrelated" {
						extra = strings.Replace(extra, "web", "someone-else", 1)
					}
					c["replicasets.apps"] = strings.TrimSuffix(rs, "]}") + "," + extra + "]}"
				}
				return nil
			}}
			r, err := Inspect(context.Background(), k, Options{Namespace: "app", Resource: "deployment/web", To: "b", AuditEvictions: true})
			if mode == "unrelated" {
				if err != nil || !r.EvictionsAudited {
					t.Fatal(err)
				}
			} else if !errors.Is(err, errEvictionDrift) {
				t.Fatal("missed controller drift", err)
			}
		})
	}
}
