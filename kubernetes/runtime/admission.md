# Inspect replacement admission for a standalone Pod

A Pod that already has a `nodeName` needs a new UID and sandbox to run on another worker. The planner can test whether a single-container replacement would retain the original application settings. This is an optional check. A match never authorizes checkpointing, traffic changes, eviction or scheduling.

## Preview before reserving

```sh
kubectl cmotion plan pod/cache -n warehouse --to worker-02 --audit-admission
```

Use a trusted kubectl and an explicit context or kubeconfig. This option sends the complete proposed Pod, including its environment and annotations, **to the same namespace and API server**. The request goes through Kubernetes admission and may be visible to admission webhooks and API audit logging. Keep workload data and local credentials private. The plugin pipes JSON via stdin, suppresses create diagnostics that might echo the manifest and prints only a comparison. It never prints the submitted manifest or the simulated Pod UID.

[Kubernetes server dry runs](https://kubernetes.io/docs/reference/using-api/api-concepts/#dry-run) run admission, defaulting and validation without saving the Pod. They require the same authorization as creation. The plugin invokes [kubectl create](https://github.com/kubernetes/kubectl/blob/v0.34.1/pkg/cmd/create/create.go#L250-L266) with `--dry-run=server --validate=strict`. There is no client-side fallback or retry as a real create. In addition to the usual inventory reads, this option needs `get pods` in scope, `get runtimeclasses.node.k8s.io` for `cmotion` and `create pods` in that namespace. The stock operator does not need more privileges. Do not give a read-only account Pod creation rights just to inspect a pending copy.

## Check a real reservation

If a trusted coordinator has already created a gated copy, use its name and the original Pod as follows.

```sh
kubectl cmotion plan pod/cache -n warehouse --to worker-02 \
    --compare-reservation copy-0123456789ab
```

This separate option uses only GET and list access. It reads both Pods and the RuntimeClass. It never creates, modifies or deletes a copy. The proposed name must be `copy-` followed by twelve lowercase hexadecimal digits. The real object must be Pending, unbound and without an assigned IP or container status. The [scheduling gate](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-scheduling-readiness/) must already be present at creation. A pending Pod carries a real UID and resource version. A dry run cannot predict either value.

Both options also work on `check pod/NAME` or `move pod/NAME --dry-run`. Use one option at a time. They reject controller and node scopes, supervised journals and live commands. Controller-managed replacements require the ReplicaSet or StatefulSet admission protocol described in the [runtime design](architecture.md#controller-identity).

## Interpret the comparison

The [builder](../internal/replacement/standalone.go) uses the complete source Pod spec. A named image tag needs a fresh [CRI and OCI comparison](oci.md) of the running digest. There is no registry tag resolution. A manifest already pinned to the exact running digest can be previewed directly.

The default comparison covers a stable standalone Pod, one running container, no volume, explicit `automountServiceAccountToken: false` and `enableServiceLinks: false`, default scheduler and a compatible original hostname. Host or shared namespaces, active lifecycle hooks, liveness or startup probes, ephemeral or init containers, unknown runtime and readiness gates and pre-existing routing labels are excluded. Other independent blockers in the plan remain in effect. The optional [retained local PVC comparison](local-import.md) adds one writable mount and an explicit standby claim for the isolated local pair.

The builder retains commands, arguments, environment, security settings, resource requests and limits, restart policy, placement constraints, labels and annotations. It omits status and generated object metadata. It removes the old node binding, preserves the original effective hostname, pins the image digest and selects the destination's matching hostname label. It sets the `cmotion` RuntimeClass, a scheduling gate, a readiness gate and the pending copy's routing label. It refuses to relax conflicting user placement rules. The lab's previous cMotion copy can replace its own hostname pin. The scheduler must still evaluate all scheduling constraints.

Read `pods[].admission.result` and the rest of the plan together.

| Result | Meaning and action |
| --- | --- |
| `match` | The observed identity, labels, annotations and complete spec match. A live reservation also reports the actual Pod reference. Recheck all independent fences. |
| `changed` | Look at the four comparison booleans. Investigate injected containers, modified commands, added volumes, missing gates, new owners, finalizers and policy changes. |
| `stale` | The source Pod or RuntimeClass changed during comparison. Start over with a new inventory. |
| `ineligible` | The observed Pod, image, handler, placement or gate state is outside the comparison profile. Review the blockers. |
| `unavailable` | Check Pod creation authorization, quota, API compatibility, webhook support for dry runs and namespace policies. Failure to read an object can also stop the command before it returns a report. |

A dry run cannot reserve scheduler resources or guarantee the same result on the next request. The lab compares the real unscheduled object with the same source and RuntimeClass versions, then records the comparison in the ownership journal. The scheduling gate removal tests the actual Pod UID, resource version and original gate. A new RuntimeClass invalidates the previous owner history. The live test also introduces a second, deliberately modified unscheduled copy and confirms its rejection before any runtime ticket exists.

The production plugin remains inspection-only for ordinary Pods. Runtime, storage, routing, application continuity, source retirement and crash recovery each require separate evidence. Use the companion `tests/runtime/README.md` for the isolated test.

## Prepare the actual standalone Pod

This experiment extends the [guarded HTTP profile](withdrawal.md). A local queue identifier is independent of the Pod, container, explicit hostname and Service name. The Service uses a two-label selector. The original Pod has no cMotion labels, no `app` label, no owner reference and the normal runc handler. The first process runs before RuntimeClass creation.

The driver uses [prepare-pod](../cmd/cmotion-decision/template.go) after the first two verified memory transfers. The decision tool takes the engine lock, verifies the transaction is still in `Copying` and checks the dry run, OCI audit, source container and transfer evidence. It accepts a fresh API Pod over a private pipe. [The running task check](../internal/plan/live.go) matches the resource version, identity, image digest, IP, restart count, start time at API precision, readiness, QoS, handler and effective hostname. [The builder](../internal/replacement/standalone.go) uses the same transformation as the server-side preview. It preserves labels, annotations, resources, security context and workload fields. The destination receives a different Pod UID and a transaction-specific name.

The tool returns only an unscheduled manifest on a pipe to the trusted driver. The manifest can include private workload values. The journal keeps identifiers, comparison results and the fixture fingerprint. The command cannot contact Kubernetes, persist a manifest, set readiness or release a restore. The driver performs the real create only in the disposable lab, compares the actual admitted object and uses UID and version preconditions before ungating it. On return the prior cMotion node pin can change and the original hostname must survive. The original Service UID and selector are restored at the end of each move.

Reproduce with `LIVE_TEMPLATE=1` and `GUARDED_RESTORE=1` in the matching cMotion-testing `tests/runtime/README.md`. A changed source version must fail before emitting any manifest. The second control creates an unscheduled object with a different environment and annotation. It must fail live comparison before any runtime ticket. A timeout or ambiguous response grants no authority to repeat a write. This test still requires a qualified process, an isolated writer, a known HTTP protocol and the verified Service path. Arbitrary existing Pods remain inspection-only in the public plugin.

On 30 December 2026 UTC two complete Docker Desktop K3s runs included six committed moves of this application, two pre-grant withdrawals and eight rejected stale versions. The HTTP counter acknowledged 14,577 writes. Median duration was 13,016.4 ms and median application hold 4,605.25 ms. The six holds ranged from 4,294.3 to 4,711.9 ms. The largest client gap was 4,721.836 ms and worst request latency was 4,700.011 ms. Median worker CPU was 0.4393 cores combined, with an 85,438,464 byte median memory change. Initial, delta and final frames totalled 12,029,904, 2,174,611 and 2,705,300 bytes. Median final to initial unframed bytes ratio was 0.373. No storage moved.

Across all workloads the two trials verified 59,015 writes, 24 committed moves, eight deliberate rollbacks, 18 controller deaths and two receiver deaths. One dial retried before sending bytes. No integrity failure was detected and no hold met one second. The second run also bound the template receipt to the admitted candidate and preview in the Go ledger. See the `2026-12-30-local-native-template` pair in cMotion-testing.
