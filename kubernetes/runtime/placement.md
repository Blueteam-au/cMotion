# Inspecting placement before a native Pod move

The [dedicated pair](ec2.md#refusals-and-recovery) exercised six placement refusals and eight moves with the topology policy enabled.

Use `--audit-placement` to include rules between Pods and explicit hard topology spread constraints in a native inspection. This is opt-in because even a workload with no affinity rules can conflict with another namespace's Pod. The default inventory retains its narrower permissions and still blocks Pods with unreviewed placement constraints.

```sh
kubectl cmotion check pod/cache -n app --to worker-02 --audit-placement
kubectl cmotion move deployment/web -n app --to worker-02 --dry-run --audit-placement --audit-routes
kubectl cmotion plan statefulset/db -n app --to worker-02 --audit-placement --audit-volumes
kubectl cmotion evacuate node/worker-01 --to worker-02 --all-namespaces --dry-run \
    --audit-placement --audit-routes --audit-volumes
```

The plugin needs **list on Pods, Nodes and Namespaces cluster-wide** in addition to its normal scoped reads. Running this command can bring manifests from every namespace into the local kubectl process. Use a trusted workstation and an appropriately authorized identity. The planner does not request Secrets. It uses one all-namespace Pod list for selection, capacity and placement. The active scope still selects which workloads, routes, controllers, budgets and volumes appear in the report. An API denial, ambiguous identity, missing Node for a live bound Pod or truncated list fails inspection. The different resource lists are independent reads.

## Reading the report

`placementAudited` indicates that the wider inventory was used. Movable Pods each get a `placement` object. Inspect the fields together with `nodeFit`, `blockers`, and `requirements`. Controller admission, source fences and provider release can still block a move. Every report remains `executable: false`.

| Field | Meaning |
| --- | --- |
| `compatible` | The modeled hard Pod placement checks passed. Separate node constraints, scheduling and live capacity checks still apply. |
| `requiredAffinity`, `missingAffinity` | Number of required terms and how many lack a stationary matching peer in the destination domain. |
| `requiredAntiAffinity`, `incomingConflicts` | Number of hard exclusions and conflicting peer-term pairs for the candidate. |
| `existingConflicts` | Conflicts imposed by a resident Pod or a peer that may move first. |
| `preferredTerms`, `softSpread` | Preferences counted without predicting scheduler scores. |
| `hardSpread` | One result per hard constraint in spec order. Compare `domains` against `minimumDomains` and `worstSkew` against `maximumSkew`. A blocked audit can have partial counts. |

A reported conflict does not identify a foreign tenant, disclose its labels or authorize overriding its policy. A prior cMotion hostname pin can produce `nodeFit: source-hostname` even with passing topology checks. Only the isolated coordinator can account for a pin on an already recorded Pod UID.

## Model and limits

The model uses the pinned Kubernetes 1.34.1 behavior. Review [inter-Pod affinity filtering](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/scheduler/framework/plugins/interpodaffinity/filtering.go#L113-L135), the [namespace rules](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/scheduler/framework/types.go#L865-L874) and [admission-time selector expansion](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/registry/core/pod/strategy.go#L786-L845) for the release running on the workers.

* The [affinity check](../internal/plan/affinity.go) uses the union of explicit namespaces and namespace selectors. With neither, a term applies to the declaring Pod's namespace. A null label selector matches nothing and an empty selector matches every Pod in that namespace set. Dynamic match and mismatch keys must agree with the expressions persisted on admission. A missing or stale expansion for a present key blocks the check.
* Only peers matching all required affinity terms contribute. Require witnesses outside the moving set and ignore retiring peers for positive evidence. This deliberately declines self-bootstrap and order-dependent affinity. Test hard anti-affinity in both directions, including a peer's original location and its possible destination. A standalone candidate may coexist with its source. A controller creates its replacement after eviction.
* The [spread check](../internal/plan/spread.go) follows [eligible domains](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/scheduler/framework/plugins/podtopologyspread/filtering.go#L234-L266), [node inclusion policies](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/scheduler/framework/plugins/podtopologyspread/common.go#L36-L53) and [the skew test](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/scheduler/framework/plugins/podtopologyspread/filtering.go#L301-L325). Only same-namespace matching peers count. A terminating Pod contributes zero. If eligible domains fall below `minDomains`, the global minimum is zero. The upper bound places other selected peers at the destination first and checks standalone staging both with and without the old Pod. A hard spread rule needs a nonempty selector. This can decline a feasible ordering.
* The calculation assumes unchanged application labels, a common destination and serial moves. Rescore after admission, especially if a controller rewrites a selector, label or node pin. The planner cannot see unbound scheduler assumptions, future workloads, custom plugin behavior, scheduler profiles, default cluster spread policies or every resource reservation. Validate actual binding and readiness before any traffic handoff.

## Validation

From the companion repository with the matching application checkout, run the offline HTTP test first. It uses real kubectl discovery and the locally built plugin inside a private temporary directory. Only synthetic resources are served. No VM, cloud API, existing kubeconfig or controller is involved.

```sh
CMOTION_SRC=../C4-Migrate make test-planner
CMOTION_SRC=../C4-Migrate POLICY=topology CSI=0 tests/runtime/vm.sh /tmp/cmotion-placement
```

The second command starts a privileged disposable two-worker lab. A DaemonSet provides the required peer on each worker. The Pod also excludes a blocked peer and requires two rack domains. Both the worker identities and the counts are journaled. Controller moves repeat the audit just before requesting eviction. The test attempts six incompatible evacuations before the normal one, covering node rank, taints, a missing peer, two directions of anti-affinity and a missing rack label. It must retain every original UID during the refusals. The offline test cannot demonstrate actual scheduling or execution continuity.
