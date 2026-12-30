# Preview Pod evictions

Use `--audit-evictions` to ask the API server whether each Ready Pod could be evicted **at the time of the request**. The normal inventory checks ownership, placement and matching PodDisruptionBudgets (PDBs) without a write verb. The optional preview also exercises the API server's eviction policy and admission chain. It cannot reserve a disruption slot.

```sh
kubectl cmotion plan deployment/api -n sales --to worker-02 --audit-evictions
kubectl cmotion check statefulset/db -n sales --to worker-02 --audit-evictions
kubectl cmotion move pod/catalog -n sales --to worker-02 --dry-run --audit-evictions
kubectl cmotion evacuate node/worker-01 --all-namespaces --to worker-02 --dry-run \
  --audit-volumes --audit-routes --audit-evictions
```

A namespace-scoped preview needs the [ordinary inventory reads](README.md) and `create` on `pods/eviction` in the core API group in that namespace. Whole-node previews need that permission wherever the tool tests a Pod. **This RBAC permission also authorizes real eviction requests.** Use an existing maintenance identity with the smallest necessary scope. The default plugin path and operator roles gain no new permissions.

## What the plugin sends

For each eligible Pod the [client](../internal/kube/evictions.go) sends a `policy/v1` Eviction to the core Pod eviction subresource using `kubectl create --raw`. The URI contains `dryRun=All&fieldValidation=Strict` and the nested `deleteOptions.dryRun` contains only `All`. Preconditions pin both the Pod UID and resource version. There is no option in that client to issue a live eviction or bypass the API with a delete. Kubernetes [requires the dry-run settings to agree](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/registry/core/pod/storage/eviction.go#L100-L115). Its [PDB check](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/registry/core/pod/storage/eviction.go#L386-L413) skips the budget update during a dry run.

`evictionsAudited` records that the preview ran. Look at each Pod's `eviction` value and all the other blockers.

| Value | Interpretation |
| --- | --- |
| `accepted` | The server returned a successful v1 Status for this one preview. Static blockers still apply. |
| `unconfirmed` | There was a refusal, an access or transport failure, or no usable acknowledgement. Check the current PDB, RBAC and admission policies. The plugin omits raw admission responses. |
| `ineligible` | The source is unstable, terminating, already on the target or otherwise ineligible. No request was sent. |
| `retained` | The planner skipped a terminal, mirror or DaemonSet Pod. Other safety checks still decide whether this Pod blocks maintenance. |

The planner reads the scoped Pod and PDB lists again. It rejects changes to selected Pod membership, UID, version, node or matching budgets. It re-reads the relevant controller chains and includes Deployment ReplicaSets so that a new revision invalidates the preview even before a replacement Pod starts. A change between reads requires a fresh plan. These individual observations are not a joint transaction. A webhook that cannot honor [server dry run](https://kubernetes.io/docs/reference/using-api/api-concepts/#dry-run) can prevent confirmation. For refusals, check the [Eviction API status codes](https://kubernetes.io/docs/concepts/scheduling-eviction/api-eviction/) with an authorized operator. Do not infer a PDB denial from a timeout.

## Sequencing and recovery

A Deployment with two Ready replicas and one available disruption can return **two accepted previews**. Both requests see the same unconsumed budget. Use serial handoffs. Re-inventory before each real eviction, check the actual API acknowledgement and wait for the new owner, readiness, Service publication and budget recovery before proceeding. A denied preview cannot authorize source retirement, a forced deletion or a restart. Every native planning report remains `executable: false`.

In the disposable qualification harness the [evacuation journal](../cmd/cmotion-decision/evacuation.go) remembers when this audit is enabled. It requires fresh accepted results for all remaining members on every scan, including after coordinator recovery, and still requires the other membership, ownership, route and storage proofs. Empty inventory requires an audited final scan. Test with `AUDIT_EVICTIONS=1` and the imported controller profile in `cMotion-testing/tests/runtime/README.md`.
