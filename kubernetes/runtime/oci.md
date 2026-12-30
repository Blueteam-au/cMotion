# Compare an existing Pod with containerd's stored OCI spec

The [dedicated pair](ec2.md) added live stored OCI comparisons to all 284 attempted transactions in the 22 accepted trials, including deliberate rollbacks.

The optional audit inspects an already-running Pod under the normal containerd runc v2 handler. It works without a custom RuntimeClass or workload changes on the source. Use it to find incompatible images, mounts, namespaces, security settings and cgroup layouts. A clean inventory grants no authority to checkpoint, restore, release a volume or remove a Pod.

## Collect and compare

Follow the [worker client build and identity checks](README.md#compare-with-containerd-on-the-source-worker). Use a dedicated, trusted worker administrator. Access to the local containerd socket gives broad node privileges even though the client issues only reads. Do not mount the socket into an application Pod.

On the source worker, substitute the current Pod UID and full container ID. Omit `--socket` for the standard containerd socket.

```sh
umask 077
./cmotion-cri inspect --audit-oci --socket /run/k3s/containerd/containerd.sock \
  --pod-uid "$POD_UID" --container-id "$CONTAINER_ID" > task.json
```

Use a trusted channel to return the private JSON file. Collect one line per running application container and native sidecar. Concatenate the original lines without sorting keys. Run the comparison promptly from the administrative client.

```sh
kubectl cmotion check pod/postgres-0 -n sales --to worker-02 \
  --audit-oci --cri-evidence task.json
kubectl cmotion move deployment/web -n sales --to worker-02 --dry-run \
  --audit-oci --cri-evidence - < web.jsonl
```

A check prints a report and exits nonzero on blockers. Use `plan` to get a report regardless of blockers. The flag requires a complete set of audited observations. Supplying enriched records also enables the checks automatically. Omitting the flag and using only the original CRI receipts preserves the previous comparison. Missing running containers block a plan. Invalid or mixed records fail the read.

The report contains `ociAudited`, a `cri` comparison and public `oci` findings per container. Check both the identity result and the blockers. A container with the expected image can still conflict on the runtime, start time or sandbox.

For a single non-root init process, `cmotion-cri inspect --audit-execution` adds [live Linux layout observations](execution.md) to the stored OCI audit. Use `compare-execution` with the private source receipt to compare a new task. This observation alone cannot establish application continuity.

## What the evidence establishes

[CRI v1](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/cri-api/pkg/apis/runtime/v1/api.proto) allows runtime-specific information in verbose status. [Containerd 2.1.4](https://github.com/containerd/containerd/blob/v2.1.4/internal/cri/server/container_status.go#L127-L168) reads its stored spec into `info.runtimeSpec`. The [current implementation](https://github.com/containerd/containerd/blob/main/internal/cri/server/container_status.go) should be rechecked for each new version. This extension is optional.

Two verbose reads bracket the sandbox and statistics calls. The task identity and raw runtime spec must remain identical, including fields absent from the report. The worker checks the [containerd annotations](https://github.com/containerd/containerd/blob/v2.1.4/internal/cri/annotations/annotations.go) against the exact Pod, namespace, sandbox and container. It opens no paths named by the spec. The client never exports a copy or digest of the whole spec.

| Finding | What to verify |
| --- | --- |
| Image | The Pod request and OCI annotation agree. An exact digest must match the running CRI and Kubernetes image ID. An explicit tag can match only the same repository with a running digest. The report still shows `digestPinned: false` for a tag. Pin any replacement to that verified digest. There is no registry lookup or tag refresh. |
| Cgroups | The full leaf must match the Pod UID, container ID and reported QoS for cgroupfs or systemd. |
| Namespaces | The [OCI layout](https://github.com/opencontainers/runtime-spec/blob/v1.3.0/config-linux.md#namespaces) must have private PID, mount and cgroup namespaces. IPC, UTS and network must refer to one sandbox process across all members. |
| Security | Compare the effective declared UID and GID, read-only root, no extra capabilities, privilege restrictions, terminal, hooks, devices and ID mappings. Seccomp, AppArmor and SELinux fields report presence only. Verify equivalent profiles separately. |
| Mounts | Check six system and five sandbox or kubelet mounts. Match volume plugin, PV or Pod volume name, destination and read-only mode. Both the standard containerd and K3s sandbox roots are recognized. Unknown binds, shared propagation, missing entries and duplicate destinations block the check. |
| Storage | A matching bind does not establish file consistency or exclusive access. Retain the [mount](mounts.md), [snapshot](snapshots.md) and provider checks and require a real writer fence. |

The private receipt includes comparison hashes and a checksum bound to the CRI identity. Treat them as sensitive. They detect inconsistent files but cannot authenticate a worker. Records must be at most 120 seconds old and no more than five seconds ahead of the client. The planner rechecks expiry before reporting. For failures, check time synchronization, current UIDs, exact image spelling, worker runtime version and expected cgroup and kubelet paths. Recollect after any restart. A changing spec, missing extension or unsupported layout has no automatic fallback.

This describes containerd's stored intent. Runtime modifications, current kernel state, writable data, open sockets, commands, environment equivalence and restore compatibility need independent checks. The isolated experiment still requires its own bundle fingerprint, observed kernel membership, fenced ticket, tracked shim process, continuity witness and readiness checks. No worker privileges or supported restore profiles change with this option.

## Reproduce without a cluster

```sh
go test ./kubernetes/internal/ocistatus ./kubernetes/internal/cristatus ./kubernetes/internal/plan
make check-cri
CMOTION_SRC="$PWD" make -C ../cMotion-testing test-planner
```

The companion test runs an in-memory gRPC fixture and uses the resulting private receipt with real kubectl and the built plugin against a simulated, read-only API. It verifies a tagged source, four conflicting API observations and output redaction. For a separate disposable live test use `DIRECT_CRI=1 AUDIT_OCI=1` with the [lab](README.md#run-the-experiment).
