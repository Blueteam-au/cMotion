# Moving the same local PVC between workers

A local PersistentVolume usually refers to one node's disk. The [two-claim protocol](local-import.md) leaves both bindings alone. This separate experiment keeps one PV and one PVC across every Pod replacement. It requires a dedicated filesystem at the same absolute path on both workers, an existing volume with exactly one worker in its placement rule, and an exclusive fenced writer.

## Kubernetes prerequisites

Kubernetes introduced [mutable PV node affinity](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#updates-to-node-affinity) as an alpha feature in 1.35. The [v1.35.12 validation code](https://github.com/kubernetes/kubernetes/blob/v1.35.12/pkg/apis/core/validation/validation.go#L2125-L2134) still protects an existing placement rule when the feature is off. The disposable worker image uses K3s v1.35.12+k3s1 and enables `MutablePVNodeAffinity` on the API server and both kubelets. The normal operator installer, runtime handler and default lab leave cluster feature gates alone.

The [upstream feature description](https://kubernetes.io/blog/2026/01/08/kubernetes-v1-35-mutable-pv-nodeaffinity/) assumes a separate data mover. Changing affinity does not transfer bytes, force a process to stop, revoke a mount or exclude an old writer. Existing processes can survive a change and cached placement decisions can lag. This protocol holds the candidate behind a scheduling gate, pins its destination independently and requires retirement of the old UID before a real patch.

## Opting in

Only the disposable lab profile accepts `cmotion-catalog`, a single retained 1 GiB local filesystem volume bound to a same-named ReadWriteOnce claim in `motion-runtime`. Its sole mount is `/data`. The [planner](../internal/plan/replica.go) inspects all PVCs, PVs, Pods and VolumeAttachments. The trial refuses additional claims, external users, alternate paths, worker identity changes, unknown access modes and unsettled claim state. These assumptions require exclusive cluster administration and do not cover out-of-band mounts.

```sh
kubectl cmotion move pod/inventory-cache -n motion-runtime --to worker-b \
  --include-volumes --retain-local-claim --audit-admission --dry-run
kubectl cmotion plan pod/inventory-cache -n motion-runtime --to worker-b \
  --audit-volumes --retain-local-claim --compare-reservation "$pending"
```

These commands check the Pod and storage proposal. Only the private trial has credentials to test a PV update. A live [NativeMigration request](requests.md) must additionally opt in through `--native-lab --include-volumes --retain-local-claim`. The spec carries the current claim and volume UIDs and both resource versions. Omitting the retention flag cannot turn an ordinary target-claim request into an affinity edit.

## Handoff and recovery

1. Read the actual PV through the [placement verifier](../internal/localproof/affinity.go). Pin the active worker, claim reference, volume UID, version, previous handoff marker and digest of the remaining object. Record that observation with the source template and compare it with the real unscheduled Pod. Reuse the two live copy passes and exact Redis append log checks from the two-claim trial.
2. Send a server-side dry run of the prospective PV patch under a separate short-lived identity. Verify the returned object against the expected change and the unchanged live object. Require a failed version check as a negative control. The authority rejects a preview as evidence of persistence.
3. Hold writes. Finish the frozen memory and disk copies. Evict with UID and version preconditions, verify the old process is gone, then wait for its exact deleting, terminal API record to disappear. Recheck the gated candidate and require zero local mounts on both workers. Rename the original directory to its private retired location. The target still contains only an unpublished final replica.
4. Persist `RelocatingPV`. This is the only phase in which the [decision process](../cmd/cmotion-decision/affinity.go) can authorize a real PV change. Test the old UID, resource version, claim UID and complete old affinity in one JSON Patch. Replace the affinity and add a per-transaction marker atomically. Require a fresh GET matching the expected result and a changed version. Resource versions are opaque.
5. After a lost response, reread both directories, the exact gated Pod and both bindings. The original version and content permit the same conditional operation. The new placement with this transaction's marker and unchanged remaining content permits confirmation without another patch. A different observation blocks recovery. Require unmounted workers throughout. Verify the acknowledged version before publishing the target directory and again before scheduling.
6. Require a new sandbox and kubelet-managed task, matching process layout, unchanged volume fingerprint, matching original data, write sequence and descriptor offset. Verify readiness, routing, single-writer ownership and resumed writes. Pin the new placement in the ownership journal for the next trip.

## Measured placement changes

Three completed K3s 1.35.12 trials on ARM64 Docker Desktop used the opt-in feature. The pilot interrupted the controller immediately after the patch. Two runs through the request API used `a39ae9b` and testing revision `8b7ec68`, interrupting before the patch in one run and after it in a two-round-trip run. See the companion `2026-12-31-local-native-retained-placement` CSV pair.

All eight Redis handoffs changed node placement and preserved the original PV and PVC UIDs. The client verified 29,356 Redis writes. Across all four workloads the three runs recorded 32 commits, nine rollbacks, 128,361 verified writes, 21 migration-controller interruptions, three receiver interruptions and no detected integrity failures. The two request runs reconciled 21 requests and four interrupted request acknowledgements. Neither the one-second nor 500 ms goal was met.

| Measurement on the eight Redis moves | Result |
| --- | --- |
| Duration, median | 21,274.4 ms |
| Hold, minimum / median / maximum | 11,531.8 / 12,875.4 / 15,069.8 ms |
| Largest client gap / request latency | 15,087.189 / 15,067.149 ms |
| Worst pre-copy latency | 895.272 ms |
| Placement verification and any patch by the finishing controller, median | 1,065.5 ms |
| Recovery time on the three interrupted moves, median | 7,661.0 ms |
| Memory checkpoint bytes, initial / delta / final | 54,018,678 / 15,609,317 / 23,831,430 |
| Storage payload bytes, initial / delta / final | 12,980,609 / 15,750 / 127,500 |
| Median final-to-initial memory ratio | 0.37115 |
| Median worker cores / worker memory delta | 0.37315 / 85,553,152 bytes |

The timing includes the checks around the decision. A recovery read can find the patch already applied. Worker sampling includes unrelated cluster activity. The workers share one kernel. An earlier attempt refused an apparent extra claim consumer after source eviction. It left placement unchanged and the replacement gated, and is excluded. The verifier now waits only for the exact terminating source UID to disappear, with a deadline and a fresh inventory. It still refuses any other consumer.

## Operational limits

The test uses a separate ServiceAccount with `get` and `patch` limited to `persistentvolumes/cmotion-catalog`. The role cannot constrain which fields a patch changes. The privileged trial driver, private decision journal and both workers must remain trusted. Do not grant this role to application Pods. The request submitter and status reporter cannot patch any PV.

If a placement preview fails, keep the original writer. If a check fails after retirement, preserve the journal, checkpoints and both directory identities, keep the gate closed and reconcile the exact last permitted step. Never restore an image as a substitute for a missing owner. This experiment does not support an arbitrary existing local disk, CSI driver, production feature-gate rollout, node loss, storage partition or manual edits during a move.
