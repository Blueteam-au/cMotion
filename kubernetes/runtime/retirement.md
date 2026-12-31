# Confirm retirement of a single-container Pod

Checking that the original container has gone is insufficient for restartable Pods. Kubernetes [defaults to Always](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#container-restarts). A kubelet may start another container with a different runtime ID under the original Pod UID. A Pod with a deletion timestamp [should no longer restart](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/container/helpers.go#L72-L89). The [terminating Pod worker](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/kubelet.go#L1950-L1971) must still stop running containers. Neither an accepted eviction nor disappearance of an API object is sufficient evidence of worker state.

## Read-only worker check

The optional [CRI binary](../cri) adds a `retirement` operation. Run on a trusted Linux node with the host's cgroup v2 hierarchy in the same mount namespace for both observations. Use full containerd IDs from a verified source receipt. Keep receipts private. The socket gives its owner runtime administration privileges. The client uses only observations.

```sh
make check-cri native-cri NATIVE_ARCH=amd64
```

On the source worker, collect the active scope before any eviction. Substitute the socket used by that kubelet.

```sh
umask 077
cmotion-cri retirement --state active --socket /run/k3s/containerd/containerd.sock \
  --pod-uid "$POD_UID" --container-id "$CONTAINER_ID" --sandbox-id "$SANDBOX_ID" > active.json
```

After an independently authorized, UID- and version-preconditioned eviction and confirmation that the original API identity has gone, check the same worker again.

```sh
cmotion-cri retirement --state retired --socket /run/k3s/containerd/containerd.sock \
  --pod-uid "$POD_UID" --container-id "$CONTAINER_ID" --sandbox-id "$SANDBOX_ID" > retired.json
```

The [comparison](../internal/cristatus/retirement.go) requires an active receipt for the exact observed CRI task with zero previous attempts. All fields except state must remain identical. **A retired receipt alone is meaningless.** A different worker could have no record of the Pod. The endpoint digest includes the boot ID, mount namespace, local socket and cgroup view. It detects ordinary replacement. It does not authenticate a hostile worker.

The [client](../cri/retirement.go) uses CRI v1 [Version, ListPodSandbox and ListContainers](https://github.com/kubernetes/cri-api/blob/v0.34.1/pkg/apis/runtime/v1/api.proto#L33-L64). It queries by UID label and separately by sandbox and container IDs, twice. A second task, changed attempt, foreign sandbox, unrecognized state or RPC error invalidates the result. The retired view permits absent records or the exact original exited container and non-ready sandbox. Every supported cgroup parent and leaf must be absent or unpopulated. This covers descendants, including any new container. The existing runc task and specific cgroup disappearance checks still apply.

## Reproduce the negative control

Use an isolated Docker engine and the matching testing checkout.

```sh
CMOTION_SRC=../C4-Migrate CSI=0 DIRECT_CRI=1 POD_SCOPE_ONLY=1 \
  tests/runtime/local.sh /tmp/cmotion-retirement
```

The test runs before installing a RuntimeClass or webhook. One disposable Pod is evicted normally. The other runs a short-lived process that exits naturally so the kubelet creates another attempt. On Docker Desktop with K3s 1.34.1 the original container disappeared but the new attempt retained its Pod UID. The whole-Pod observation correctly refused retirement. A second worker's absence evidence was also rejected. Neither test is counted as a live migration.

No node partition, forced deletion, worker reboot or storage release is qualified by this observation. A failed comparison leaves source ownership unresolved.

## Restartable standalone migration

`RESTARTABLE_PODS=1` in the isolated Docker pair exercises a previously running catalog with the default `Always` policy and Memcached with `OnFailure`. It preserves that policy through the [admission preview](admission.md), the real reservation, the journal, the ownership record and the evacuation queue. Per-container overrides, storage, multiple containers, other applications and controller ownership are excluded. The general planner keeps its restart blocker.

1. Bind the exact source UID, first task, CRI instance, sandbox, worker evidence and API version. Prepare the new sandbox with the restore-only adapter waiting and the readiness gate closed.
2. Hold writes, verify the application witness, freeze and seal all three checkpoint layers. Verify the pending task, original source and version again. Persist `Evicting`. Request a versioned policy eviction. Unconfirmed replies leave both sides fenced.
3. Record `Evicted` only on an affirmative response. This decision is irreversible. Verify that the API identity has disappeared, the original task and cgroup are gone, the same CRI and cgroup view attest retirement of the whole UID and the waiting candidate is unchanged. The [decision validator](../cmd/cmotion-decision/restart.go) requires both receipts before `Restoring`. Recovery from `Evicted` rechecks these facts and never thaws the source.
4. Restore through kubelet's original CreateContainer request for the new Pod. Require the original in-memory identity, counters and checksum, an initial container attempt and a unique ready Service target. Verify the next write and the final source fence.

The first complete Docker Desktop ARM64 round trip included four restartable standalone moves, four controller moves, three deliberate rollbacks and 20,205 verified writes with no detected integrity failures. The coordinator was killed after Memcached eviction on the outbound trip and after restore on the return. Median application hold across all eight was 7,112.75 ms. In the four standalone moves median time from Frozen to accepted eviction was 269.45 ms. From acceptance through confirmation of whole-Pod retirement it was 3,131.7 ms, including a recovery. These measurements are specific to this lab.

After all moves and final client checks, the test asks the restored catalog to exit. It verifies the original task's exact CRI start and finish times, exit status and logs. Kubelet retries an `Always` Pod. The restore-only handler must refuse to reuse its ticket, leaving the Pod unready with no running task. This default cannot supply ordinary automatic post-exit restarts. An earlier attempt completed eight journals but waited for Pod phase `Succeeded`, which is inappropriate for `Always`. It failed the exit check and is excluded from results.

The [guarded HTTP experiment](withdrawal.md#prepare-an-existing-pod-with-the-default-restart-policy) extends this protocol to an admitted live Pod template with a defaulted restart policy. It includes a pre-eviction rollback and recovery of the first worker grant after retirement. The driver [checks the waiting IP and endpoint membership](withdrawal.md#verify-the-waiting-address-and-unchanged-service) before it authorizes eviction, restore or publication.

## Surviving a coordinator crash at eviction

An accepted [Eviction API request](https://kubernetes.io/docs/concepts/scheduling-eviction/api-eviction/) can outlive its caller. The API [returns success](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/registry/core/pod/storage/eviction.go#L287) without identifying the original Pod in the Status. The witness experiment hands submission to a separate trusted process. Only the first outbound, memory-only Memcached move in a one-round Docker run can use this option.

1. The normal coordinator checks the restartable Pod and persists `Evicting`. A separate process checks the lab, source, gates, reservation and held process again.
2. The [Go decision process](../cmd/cmotion-decision/eviction_witness.go) holds the ledger lock. It persists `Submitting` before sending one order over a private pipe. The order covers namespace UID, transaction, source Pod UID and resource version, source task, gated UID and task, and the final sealed checkpoint digest.
3. The submitter matches that order and sends one POST through a private [filtered kubectl proxy](https://github.com/kubernetes/kubectl/blob/v0.34.1/pkg/proxy/proxy_server.go#L80-L106) with both deletion preconditions. A separate HTTP request avoids [client-go retry behavior](https://github.com/kubernetes/client-go/blob/v0.34.1/rest/request.go#L448-L457). The fault test kills the coordinator after the submitter observes a successful Status and before it returns the reply to the decision process.
4. On a complete, matching reply the ledger advances atomically to `Evicted` and clears `Submitting`. Recovery still requires all retirement and continuity checks. A missing acknowledgement *after* the ledger write can be recovered from that ledger. The marker used for test synchronization cannot authorize a restore.

A lost submitter, unreadable reply, policy refusal or interruption before the final durable decision leaves this experiment fenced. Do not retry the POST, edit the journal, thaw the source or start the candidate. Preserve the private evidence and tear down the disposable trial. The normal coordinator's earlier explicit PDB rejection test is a different path. This protocol trusts the independent submitter and a surviving authority. It cannot resolve a lost API response by observing that the Pod has disappeared.

The local trial verified 20,509 writes, eight committed moves and three deliberate rollbacks. The interrupted move preserved the original state and resumed with a 6,651.7 ms hold and 4,819.7 ms of recovery. The interval from receipt of the checked response to confirmation of the durable decision was 13.88 ms including the coordinator death. This interval excludes API latency and worker retirement. The eight holds ranged from 5,663 to 8,653.3 ms. No integrity failures were detected.

## Comparing source retirement

Two additional local runs used the same snapshot, two round trips, the same four workloads and the same injected faults. Each had 16 committed migrations, three intentional rollbacks and eight restartable Pod moves. In one run `POD_STOP=1` asked CRI to stop the exact evicted task with zero timeout. Of those eight Pod moves, seven used this request. The interrupted outbound Memcached eviction waited for normal kubelet cleanup. No stop was issued on recovery. The table includes that interruption in both runs. Each timing is the median for the eight standalone moves in milliseconds.

| Source cleanup | Eviction response | Response to confirmed retirement | Application hold | Longest client gap per move |
| --- | ---: | ---: | ---: | ---: |
| Kubelet | 281.85 | 2,821.75 | 7,269.85 | 7,285.722 |
| Explicit stop after eviction | 273.65 | 1,791.8 | 6,329.7 | 6,347.470 |

Across all workloads the two runs verified 70,492 writes, with one dial retry before sending data and no detected integrity errors. The slowest individual client request across all workloads was 8,138.977 ms with kubelet cleanup and 8,401.584 ms with explicit stop. Neither trial had a sub-second hold. Two runs on one Mac do not establish a general performance improvement.

For this test the source must be terminating, frozen, storage-free and without lifecycle hooks. The coordinator checks the durable `Evicted` record, worker scope, actual Pod UID and deletion, prior application witness, three sealed layers and blocked destination before issuing the stop. This can bypass normal graceful application termination. It is inappropriate for arbitrary workloads. A StopContainer response never authorizes restore.

## Explicit restart after the trial

Only a separate `cmotion_postexit` build tests a single ordinary kubelet create after the original restored catalog has successfully exited. `make native-runtime` omits the feature. Never deploy this test build on a shared worker. The private directory and trusted test supervisor are the authorization boundary. The file is not a signed attestation.

* Finish the evacuation and every verification first. Hold all clients. Withdraw the original Service selector, close the custom readiness condition and wait for all endpoints for the catalog to disappear. Only then request a clean exit. Verify the exact CRI task, logs, zero status, original cgroup removal and the refusal of kubelet's first retry.
* The [journal](../cmd/cmotion-decision/postexit.go) checks the completed queue, final owner, original Service and namespace UIDs, source and destination UIDs, runtime identity, start time and OCI digest. It permanently closes that lab before returning a [90-second permit](../internal/postexit/permit.go). Its last migration owner is now historical. An exact retry cannot extend the expiry. All new moves, evacuations and recoveries are denied.
* The [test adapter](../cmd/cmotion-runc/postexit.go) checks the same container spec, image, sandbox, past claim and completed start. It observes that the original task and cgroup are still gone. It grants one fresh create and one start for that new container ID only. Failed attempts consume the corresponding claim.
* Check kubelet status, shim, CRI, PID, exec, empty keys and a different run ID. The closed gate and withdrawn Service remain in effect. Destroy the pair. This explicit post-exit start is never counted as a migration or a rollback.

The separate local trial committed eight migrations and verified 21,592 writes with two retries before sending bytes. Afterward kubelet started the empty catalog on attempt 2 in 12,359.4 ms from permit delivery, under the same Pod UID and sandbox. The new process had zero fixture keys. Its traffic remained blocked. The test does not support re-enrolment, continued availability after a crash, automatic restarts or cold recovery of an interrupted migration.
