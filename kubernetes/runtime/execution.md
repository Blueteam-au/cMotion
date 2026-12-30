# Check execution layout across a Pod replacement

A container image, command, Pod template and a passing readiness probe can all match after a cold start. Linux and CRIU offer another observation independent of the application. cMotion can now compare the layout of the original and restored process alongside the application's own identity and verified writes.

## Inspect a running task

Build `make check-cri native-cri NATIVE_ARCH=amd64` or substitute `arm64`. Use the [node client](README.md#compare-with-containerd-on-the-source-worker) from a trusted administrative session on the actual worker, in the host's PID, mount and cgroup namespaces. A local CRI socket has broad privileges. Do not mount it in application Pods.

Capture the original Pod UID and full containerd ID using an independent Kubernetes read. The socket defaults to `/run/containerd/containerd.sock`. For K3s, use the override below.

```sh
umask 077
./cmotion-cri inspect --audit-execution --socket /run/k3s/containerd/containerd.sock \
  --pod-uid "$SOURCE_UID" --container-id "$SOURCE_ID" > source.json
```

This command includes the [OCI audit](oci.md). It reads container and sandbox status and statistics, and checks the selected init process twice on the host. There is no application command, process pause, checkpoint, namespace entry or API write. No cMotion RuntimeClass is required on the source. The private record contains task identities, a timestamp, comparison keys and a checksum. Use a new file in a private directory. Protect it with the same controls as other local runtime evidence.

A planner accepts this record via `--cri-evidence` and exposes only `executionLayout: true` for the optional process observation. An ordinary OCI audit omits that field. Existing Pod and volume blockers still apply.

## Compare against a new running container

Use a trusted channel to supply the complete original record to the destination worker. Verify both sets of IDs independently. Run the following read-only command after an independently authorized restore.

```sh
./cmotion-cri compare-execution --socket /run/k3s/containerd/containerd.sock \
  --source-uid "$SOURCE_UID" --source-container-id "$SOURCE_ID" \
  --pod-uid "$NEW_UID" --container-id "$NEW_ID" < source.json
```

The source file must contain one complete record of at most 16 KiB. The client rechecks its checksum, original UID, full container ID and [two-minute freshness bound](../internal/ocistatus/receipt.go). The destination is always a new local observation. Require synchronized clocks, a later container start, a different Pod, container and sandbox, the same namespace and container name, zero previous attempts, the same pinned running image, matching account and mount keys, comparable OCI facts and the same containerd version. Only the runc and cmotion handlers are recognized. An observed source tag can become a pinned destination digest if the actual running image agrees.

The successful output is deliberately limited.

```json
{"applicationContinuity":"unverified","processLayout":"match"}
```

A nonzero exit indicates missing, incompatible, expired or conflicting observations. Do not use an old task, a replacement file or a name-only lookup to force a match. A matching layout cannot authorize a move, prove a migration or establish single-writer safety. A process could recreate a similar layout or change its data without changing the layout. This check trusts the worker and the transport. The checksum detects accidental changes and does not authenticate a worker.

## What is compared

- Require the exact [cgroup v2 leaf](../internal/ocistatus/layout.go) for the observed UID and container ID. There must be one process, PID 1 in a private PID namespace, with a non-root OCI identity. The CRI and kernel observations must describe the same running task across both reads.
- Require full [address-space randomization](https://www.kernel.org/doc/html/latest/admin-guide/sysctl/kernel.html#randomize-va-space) and reject a process with [ADDR_NO_RANDOMIZE](https://github.com/torvalds/linux/blob/master/include/uapi/linux/personality.h). The [reader](../internal/execlayout/layout.go) holds the task directory open during the check. It refuses hidden fields or incompatible layouts.
- Compare a digest of [Linux stat fields 26–28 and 45–51](https://man7.org/linux/man-pages/man5/proc_pid_stat.5.html). These describe code and data bounds, initial stack, initial break, argument and environment bounds. The [CRIU dump](https://github.com/checkpoint-restore/criu/blob/criu-dev/criu/cr-dump.c) records these values. Its [restorer](https://github.com/checkpoint-restore/criu/blob/criu-dev/criu/pie/restorer.c) sets the saved memory layout. No application bytes, environment values, addresses or argument strings appear in the observation. Keep the digest private too.
- In the disposable test the original process predates RuntimeClass creation. The driver checks the original, frozen source, restored task and final owner. The [adapter](../cmd/cmotion-runc/layout.go) checks the claimed ticket while the restored init is still stopped, before sending `CONT`. The [decision journal](../cmd/cmotion-decision/layout.go) binds this receipt to the original execution, exact reserved UID and container ID. It also requires matching application evidence and an independent CRI comparison before commitment.

A changed task, disabled randomization, a concurrent child, host PID namespace, missing kernel field, worker restart or a changed image can invalidate the observation. An unavailable comparison after irreversible eviction leaves the destination fenced for investigation. Keep the checkpoint private and preserve the original authority. Never retry by starting the workload from its image.

## Read-only root filesystem

An empty directory called `/tmp` must already exist in the image for this path. A minimal HTTP image with only an executable reached the frozen source and failed in restore with `Can't create a temporary directory: Read-only file system`. The [CRIU pivot function](https://github.com/checkpoint-restore/criu/blob/v4.3.1/criu/mount.c#L2676-L2713) uses `tmp` as the old root. In its absence it tries to create a directory directly under the new root, which cannot succeed on a read-only mount.

Both the [runtime observer](../cmd/cmotion-runc/observe.go) and the optional direct CRI execution audit now [check the directory entry](../internal/restorefs/pivot.go) for the independently identified task. The check requires a real directory. It refuses links, regular files, inaccessible paths and a changed task or cgroup. This stricter rule avoids following workload-controlled links. It never lists the directory, writes into the image or relaxes the read-only setting. The ordinary CRI status and OCI-only checks do not establish this prerequisite.

The disposable test uses a `0555` directory, with no writable temporary volume. With the directory present the same binary moved in both directions. In a subsequent control the identical binary ran again without the directory, passed OCI inspection and was refused by both checks before any checkpoint. A refusal leaves the original running. Do not remount a running Pod to work around it.

## Measured on the local K3s pair

On 30 December 2026 UTC, three runs on [two workers sharing one LinuxKit kernel](local-native.md) completed 28 moves and nine deliberate rollbacks. Twelve of those moves began with a workload running before RuntimeClass installation, including the return trips of the same processes.

| Imported processes | Moves | Stopped layout checks | Independent CRI comparisons | Median hold | Median duration |
| --- | ---: | ---: | ---: | ---: | ---: |
| Standalone Redis, initial implementation | 2 | 2 | 0 | 7,663.65 ms | 13,746.9 ms |
| Standalone Redis, independent observation | 2 | 2 | 2 | 7,019.9 ms | 12,600.95 ms |
| Deployment and StatefulSet, two members each | 8 | 8 | 8 | 8,160.65 ms | 12,562.25 ms |
| All imported moves | 12 | 12 | 10 | 8,047.55 ms | 12,675.95 ms |

The first standalone run preceded the independent command. It used the original, frozen, stopped and running task observations. Together the four standalone moves had a 7,418.9 ms median hold. The independent command rejected a freshly started copy of the same standalone image and configuration. A correct layout by itself never passed the application checks.

Across the full runs, clients verified 89,727 writes. We killed the coordinator 25 times and interrupted three receivers. Five connection attempts retried before sending bytes. No integrity failure was detected. The longest client gap was 10,742.961 ms and maximum request latency was 10,721.385 ms. No hold or client gap met the one-second goal. These results cover imported Redis processes in the isolated trial only. Use the `2026-12-30-local-native-layout` CSV pair in cMotion-testing to reproduce the totals.
