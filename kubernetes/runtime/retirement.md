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
