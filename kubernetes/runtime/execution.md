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

## Compare the retained local pair

The default comparison rejects a change of mount keys. The [local import trial](local-import.md) adds both `--source-local-pv cmotion-worker-a` and `--target-local-pv cmotion-worker-b` to `compare-execution` on the outward trip. Reverse the names on return. This explicit comparison accepts only the two lab names in opposite order, the `motion-runtime` namespace, the destination `cmotion` handler and one writable local volume at `/data` on each side. Both mount keys must match their respective names. All other execution checks still apply.

The comparison reports `sourceLocalPV` and `targetLocalPV` alongside the layout result. It cannot check PV or PVC UIDs, file contents or the absence of other writers. The trial separately verifies the binding identities, source retirement, directory handoff, mounts, file checksums and application state.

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

## HTTP service with no in-container tools

On the same two local workers an independently started Go service ran as non-root PID 1 before creation of the RuntimeClass. The read-only image contained only a static executable and an empty directory. No shell, kubelet exec, sidecar, checkpoint callback or import API was involved in checking this application. The source already used ordinary runc and the workers already had the inactive restore handler installed.

The service is a test application. It implements an order counter with no way to set its state. At startup it generates a random 160-bit run ID and 1 MiB of random memory and opens its executable read-only. For every accepted order it reads one byte and advances a checksum chain. Every reply includes a freshly computed digest of the resident bytes, the same open descriptor number and its current offset. An external client supplies the expected identity and next sequence, checks every response, and never repeats a potentially accepted write. A new process from the same image cannot continue that stream. The [decision journal](../cmd/cmotion-decision/origin.go) requires the initial image, run ID, memory digest, descriptor and position, the [reservation](admission.md), layout match and unchanged before-and-after witness. The final process must also handle a CRI stop, report its exact sequence through kubelet logs and leave the expected container ID with exit code zero.

Two complete runs on 30 December 2026 UTC covered three round trips, 15,053 verified HTTP writes and six replacements of the HTTP Pod. The client connection to the test relay stays open. HTTP uses a new Service connection per order. This exercise does not cover existing keep-alive connections or arbitrary application protocols.

| HTTP moves only | Minimum | Median | Maximum |
| --- | ---: | ---: | ---: |
| Total duration, ms | 11,646.5 | 12,183.7 | 12,743.7 |
| Final application hold, ms | 3,529.4 | 3,993.1 | 4,314.7 |
| Maximum client gap per move, ms | 3,539.613 | 3,992.027 | 4,321.595 |
| Maximum request latency per move, ms | 3,518.460 | 3,970.892 | 4,299.606 |
| Recovery after controller loss at Commit, ms, two samples | 1,552.6 | 1,565.85 | 1,579.1 |
| Combined worker CPU, cores | 0.4369 | 0.51075 | 0.5949 |
| Combined change in worker memory, bytes | 54,611,968 | 89,280,512 | 104,300,544 |
| Final / initial checkpoint transfer bytes, before framing | 0.3429 | 0.3951 | 0.4814 |

Whole-worker CPU baselines were 0.3606 and 0.2665 cores. The samples include the applications, test clients on the workers and Kubernetes. Memory measures the change between samples and can include filesystem cache. The initial, second and final frames totalled 12,035,703, 2,233,359 and 2,741,082 bytes respectively. These runs used checksummed block reuse across full checkpoints. No persistent disk was transferred.

Across all four workloads the runs completed 24 moves, six deliberate rollbacks and 57,559 verified writes. Four dials retried before transmitting bytes. The runs included 14 controller deaths and two interrupted receivers. No integrity failure was detected. No hold or client gap met the one-second objective. See the `2026-12-30-local-native-http` pair in cMotion-testing. The second run added the preflight refusal of a separate image without `/tmp`.

Three prior attempts are excluded. CRI could not resolve a digest after import, the fixture driver still expected Redis, then the bare image failed at CRIU pivot. The last case reached a frozen source and an unready destination. The test cluster was destroyed with traffic held. It did not roll back, publish the destination or count as a successful migration.
