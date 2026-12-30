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
