# Withdrawing a staged restore

This experiment gives a frozen, storage-free standalone Pod one more safe path back to service after controller loss. It applies only to the [external HTTP profile](execution.md#http-service-with-no-in-container-tools) with a single process, `restartPolicy: Never`, a verified replacement reservation, the layout audit, direct CRI observations and a readiness gate. It does not apply to a source already evicted or to a volume handoff.

For a Pod that uses the default restart policy, see [preparation before eviction](#prepare-an-existing-pod-with-the-default-restart-policy). Recovery depends on whether kubelet can still resume the original UID.

## Who decides whether restore can start

The kubelet requests a real destination sandbox and container through containerd. The shim is blocked in OCI create. In [containerd 2.1.4](https://github.com/containerd/containerd/blob/v2.1.4/internal/cri/server/container_start.go#L238-L250) the CRI service updates the start timestamp after starting the task. A Created observation can therefore lag the actual runtime. An absent reply or an unready Pod cannot prove that a task never ran.

1. The [adapter](../cmd/cmotion-runc/choice.go) claims the one-use ticket for the exact transaction, source and target UIDs, target sandbox and container, and source process layout. A [worker observation](../cri/retirement.go) checks the UID and runtime identifiers in both directions twice. It requires one Ready sandbox, one Created container at attempt zero and no workload task in its cgroup. The controller pins this worker boot, mount namespace and containerd endpoint.
2. The decision journal records `Restoring` before the driver stages the final images and seal. Their presence alone cannot unblock this create. The worker checks the checkpoint before a grant. It arbitrates `grant` and `withdraw` with one exclusive hard link to a complete, synchronized decision file in the private per-UID directory. The [receipt](../internal/restoregate/claim.go) binds the claim to the final digest. Every matching request returns the winner. A different transaction or digest fails.
3. The adapter requires the same grant before invoking runc restore and again before continuing the stopped task. Losing the controller, the response or the client connection cannot undo a grant.

On recovery the controller first verifies the source is still frozen and the Service is unchanged. It requests a conditional withdrawal. The [decision journal](../cmd/cmotion-decision/choice.go) allows exactly one of the following paths.

| Worker result | Permitted recovery |
| --- | --- |
| Prior grant | Inspect the one gated, running destination. Check the matching active CRI observation, layout, application, frozen source and route. Only the normal durable commit can authorize publication. Never thaw the original or run restore twice. |
| Withdrawal | Remove only the expected non-ready candidate by UID. Require absence from the API and prove retirement of the entire destination UID at the same endpoint. Recheck the withdrawal, original ownership and freezer. Record `RollingBack` before thaw. |
| Missing worker state, changed endpoint, incomplete retirement, contradictory result or missing application evidence | Keep traffic held. Do not recreate the ticket, allow a fresh start or infer ownership from Pod readiness. |

A controller reconnecting in `RollingBack` must observe the winning withdrawal again, recheck retirement and find the original process still frozen. After thaw the same memory identity, checksum, open file position, route and next write are required. Loss between thaw and confirmation requires inspection. This profile assumes a serialized controller, a trusted private worker directory on tmpfs and no concurrent edits. It tolerates controller death while the workers survive. A worker reboot can destroy the evidence and is outside this recovery contract.

## Reproduction

Use the matching cMotion-testing checkout and the `GUARDED_RESTORE=1` recipe in `tests/runtime/README.md`. The runner deliberately kills the controller after staging, submits a delayed grant that must lose, then kills the recovering controller after it records `RollingBack`. On the next transaction it kills the controller after a grant wins but before recording the reply. Verify the private output with `report.py`. The public CSVs contain decisions and durations only.

To diagnose a refusal keep the private journal and inspect the worker ticket in place. The read-only `cmotion-cri retirement --state waiting` check is for the reserved Created task. Use `active` only for a running task and `retired` only after deletion. A second attempt, stale boot, changed sandbox, populated workload cgroup or competing container invalidates the waiting proof. Never remove a winning record to retry a migration.

## Measured on 30 December 2026 UTC

Two Docker Desktop K3s workers shared one Linux kernel. Two complete runs covered three round trips of the existing HTTP Pod alongside other workloads. The HTTP client verified 14,848 writes. All six committed moves preserved the memory ID, checksum chain and advancing file descriptor offset.

| Observation in ms | First trial | Second trial |
| --- | ---: | ---: |
| Recovery start to withdrawal and complete retirement | 3,550.8 | 3,625.2 |
| Recovery start to recheck after second controller death | 4,668.6 | 4,844.1 |
| Recovery start to resumed source write | 5,047.8 | 5,157.2 |
| Total application hold during rollback | 6,367.5 | 6,548.7 |
| Forward recovery after losing the grant response | 3,219.6 | 3,308.9 |

These are overlapping intervals. The six committed HTTP moves took a median 12,749.2 ms each with a median hold of 4,087.75 ms and a range of 3,970.3–4,934.0 ms. Their largest client gap was 4,933.670 ms and worst latency 4,913.429 ms. Median combined worker CPU was 0.498 cores and median worker memory change 86,024,192 bytes. The initial, delta and final checkpoint frames totalled 12,039,880, 2,318,855 and 2,844,615 bytes. The median final to initial unframed ratio was 0.4266. The application used no persistent disk.

Across all workloads the two runs yielded 24 committed moves, eight deliberate rollbacks, 59,761 verified writes, 18 controller deaths and two receiver deaths. No integrity failure or dial retry was detected. No hold or client gap reached the one-second goal. Use the `2026-12-30-local-native-guard` CSV pair in cMotion-testing. An earlier pilot is excluded. Its bundled reporter rejected a hold interval, and the pilot predated the second rollback interruption and active destination check.

## Prepare an existing Pod with the default restart policy

A separate profile combines the [live HTTP template](admission.md#prepare-the-actual-standalone-pod) and [whole-UID retirement](retirement.md#restartable-standalone-migration). The original Pod omits `restartPolicy`. [Kubernetes defaults it to Always](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#restart-policy). Killing just the old process would allow kubelet to start a different writer. The instrumented driver therefore prepares a complete waiting replacement before requesting [API eviction](https://kubernetes.io/docs/concepts/scheduling-eviction/api-eviction/). An accepted request alone cannot prove retirement.

1. Match the actual Pod spec, admitted manifest, layout, OCI records, CRI identities, Service and application witness. Keep the new UID behind a readiness gate. The runtime ticket covers only the expected reservation.
2. After the initial, delta and final transfers, place the sealed checkpoint in that worker's private directory. While the original is still frozen, `cmotion-restore-status` [checks the claimed ticket and rehashes the checkpoint](../cmd/cmotion-runc/choice.go). It cannot create a permit. Bind its pending observation to the exact transaction, UIDs, sandbox, container ID, layout and final digest. Check again before eviction.
3. The [controller journal](../cmd/cmotion-decision/choice.go) records an eviction with the original UID and resource version. Recheck the API, runtime task, sandbox, Pod cgroup and worker identity. Only after the entire original scope is retired can the journal enter `Restoring`.
4. The surviving worker can have only one linked decision. Before any new grant, verify retirement again, require an unchanged Service, recheck the pending reservation and demand the same seal. A durable grant permits inspection of that one destination. A fresh Pod, a withdrawn decision or uncertainty about runtime state blocks progress.
5. Wait for the container, verify the still-hidden endpoint, process layout, original in-memory identifier, descriptor offset, counter and hash chain. Open readiness and verify the Service and next write. The original selector stays in place. A clean shutdown after all moves must report the original task's exit and logs. A later kubelet restart attempt cannot reuse the consumed ticket.

| Interrupted phase | Authorized recovery |
| --- | --- |
| Frozen with pending seal, or explicit EvictionDenied | Prove the original remains frozen. Obtain a winning withdrawal and prove complete retirement of the waiting destination before thaw |
| RollingBack after withdrawal | Read the same withdrawal, recheck both scopes and resume the original writer |
| Evicting without a verified answer | Stop with traffic held. Do not infer permission to thaw or force deletion |
| Evicted | Complete retirement and verify the reserved destination |
| Restoring after whole-UID retirement | Recheck the same worker seal and existing decision. A pending reservation can accept its first conditional grant. A granted reservation can only be inspected. There is no path back to the retired source |

This profile covers one trusted lab writer and a single storage-free container. It excludes competing publishers, unobserved eviction responses, driver loss and worker reboot. A private tmpfs on a worker cannot survive machine loss. The test cannot provide ordinary automatic restarts after migration or a general migration endpoint for arbitrary workloads.

### Verify the waiting address and unchanged Service

A container waiting in OCI create can already have a routable sandbox while the API shows a Pending Pod with no address. The [CRI v1 sandbox status](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/cri-api/pkg/apis/runtime/v1/api.proto#L522-L568) includes its network and runtime handler. The [worker helper](../cri/waiting.go) reads that status twice around the waiting check on the same connection. It requires the same single IPv4 address, namespace, name, UID, sandbox, container, zero attempts and `cmotion` handler. It records no running PID for a Created container.

The [route verifier](../internal/plan/reservation_routes.go) consumes complete Pod, Service and EndpointSlice lists for the namespace. It rejects another Service matching either label set, an unrelated slice referencing either UID or IP, a third selectable Pod and changes to the original Service UID, version, selector or configuration. It rejects [publication of non-ready addresses](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/#conditions). The original selector stays unchanged.

| Observation | Required view |
| --- | --- |
| Before freezing and again before eviction | Only the original serves. The replacement is Pending with its gate closed |
| After retirement and again before a new grant | Original UID gone. No Ready endpoint. Same waiting sandbox and address |
| After process verification and before opening readiness | Original still absent. One running replacement at the pinned address with the readiness gate closed |
| After opening readiness | Only the verified replacement serves on the original Service |

The [journal](../cmd/cmotion-decision/reservation_routes.go) accepts receipts in order. Once the audit is active, neither recovery nor the next move can drop it. An inconclusive read allows another observation only. Never grant, thaw or mark continuity from a timeout. A failed audit after eviction requires forward recovery with the same evidence or operator inspection.

These reads are point-in-time observations across separate API objects. They do not prevent concurrent changes, police direct Pod traffic or attest to kube-proxy propagation. The experiment assumes exclusive control of the disposable namespace, trusted nodes, one writer and a client that confirms the first post-handoff write.
