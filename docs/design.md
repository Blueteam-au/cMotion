# Implementation and timing

This document describes the Docker and Compose engine. The [Kubernetes runtime design](../kubernetes/runtime/architecture.md) explains how the experimental adapter restores PID 1 through containerd, transfers controller ownership and fences storage.

## What can be staged

The controller runs locally on one of the nodes. For a two-host move it starts a local worker and an SSH worker per service. Each worker has an exclusive file lock and a durable transaction reservation. The controller runs the two host checks concurrently over separate worker streams. It waits for both replies, including on failure, before closing connections or starting the reservation phase. A worker reads Docker version, runtime and image metadata through the local Engine socket for each check. The two workers compare executable hashes for the worker, CRIU and runc to detect mismatched patches even when upstream version strings agree. No checkpoint, application data or SSH credential passes through a third-party service.

For a [Compose project](compose.md), the first service in lexical order holds the global worker lock. All secondary slots require that leader's active session and matching transaction. A remaining reservation in any slot prevents admission of a different transaction. Each service has a private runtime, image directory, optional page handler and one ordered data channel. Project operations wait for every service, including on failure. The controller journals one owner and one traffic decision for the group. Parallel transfers use wall time and a floor based on each service's measured throughput.

Docker owns the containers. A small pinned network holder publishes the service on the node's private address, and the application uses that network namespace. The holder remains outside the checkpoint. The target holder runs during pre-copy. Docker creates the target application with the correct mounts, limits and a restore-only entrypoint. A normal process launch would fail, preventing a silent cold start.

The controller uses `runc checkpoint --pre-dump` with relative parent references. The source keeps sibling directories and the receiver moves the previous verified tree under each new `parent`. One rename extends the chain without copying old layers again. Only a final checkpoint contains enough state to restore the complete process tree, including registers, open file descriptions and socket state. A running source may still change that state.

CRIU supports [stopping a restored process before execution](https://github.com/checkpoint-restore/criu/blob/criu-dev/Documentation/criu.txt) with `restore --leave-stopped` and a `pre-resume` hook. A restored process cannot consume later pre-dumps as live patches through this interface. cMotion stages the images and Docker resources while the source runs, then restores from the final image.

After verifying the final disk, the receiver mounts it in parallel with the final memory transfer. It opens the local paging socket only after verifying the whole image chain. The receiver waits for both operations to finish, including on an error. The controller checks source fencing again before issuing the separate restore command. The final memory transfer timing includes this overlapping staging work.

### Stopped restore

With `migration.stageStopped = true`, Docker passes the [runc `org.criu.config` annotation](https://github.com/opencontainers/runc/blob/v1.5.3/libcontainer/criu_linux.go) to the migration runtime. It points to a transaction-local configuration containing `leave-stopped` on the receiving worker. On a later migration the former receiver may be the source. Its worker creates an empty configuration in that path before any pre-dumps so the earlier restore option does not apply to outgoing checkpoints.

1. Before holding traffic, require one process in the original container's systemd cgroup. Threads within that process are allowed. A Docker signal to the init process cannot reliably resume a whole process tree.
2. After restore verify the receiver's exact Docker identity, cgroup, memory limit, process count, paging status and Linux signal-stop state `T`. Docker's reported running status alone cannot establish this.
3. Journal `staged`, confirm the source is still stopped and unmounted, and inspect the receiver again. Send `SIGCONT` through Docker to the same container ID. The receipt's `resume` timing includes the additional source fence, target checks and signal.
4. Only a healthy receiver can be committed. Recovery after interruption in `staged` fences and discards the candidate and then resumes the original checkpoint, including when delivery of `SIGCONT` was uncertain.

The local page handler can populate the address space while the process is stopped. The normal controller never waits for all the pages before signalling. The extra checks take time, so this option defaults to false. A workload must tolerate the ordinary pre-activation readiness window in both modes.

## Convergence

The optional top-level `migration` object is controller policy. It is copied into each move receipt and can be tuned without changing the identity of the managed service. Zero or omitted fields select the defaults.

```json
{
  "migration": {
    "stageStopped": false,
    "diskVerification": "readback",
    "baselineDiskMiBps": 0,
    "profile": "balanced",
    "targetDeltaMs": 50,
    "preferredPauseMs": 500,
    "maxPauseMs": 999,
    "drainMs": 50,
    "overheadMs": 400,
    "maxRounds": 8,
    "maxSeconds": 120
  }
}
```

| Profile | Residual transfer target | Maximum estimated total |
| --- | ---: | ---: |
| `ultra-low-latency` | 35 ms | 500 ms |
| `balanced` (default) | 50 ms | 999 ms |
| `availability` | 100 ms | 999 ms |
| `maintenance` | 200 ms | 999 ms |

Select a preset with `migration.profile` or `cmotion --profile availability move demo b`. The profile supplies defaults. Explicit configuration can set a different transfer target. The command-line profile respects explicit transfer limits and the existing total ceiling. Every profile prefers a 500 ms total interruption, or the configured limit if lower.

Even with both hard checks satisfied, cMotion can spend another live pass to shorten the interruption. It needs more than 5% improvement over the previous dirty sample. It projects the same ratio of improvement with unchanged scan cost and checks whether the next pass could reach the preferred time. During progressive pacing, it can also continue if the projected savings would at least double the remaining headroom below the hard limit. The last eligible round can proceed within the hard budget.

Round zero is a complete baseline. Each subsequent round transfers disk changes, takes a memory pre-dump and sends only the new memory layer. Live passes can briefly interrupt the process. The client harness measures across those passes as well as the final cutover.

If the first copy competes with application storage, set `baselineDiskMiBps` to an integer number of MiB/s. Zero leaves it unrestricted. The source paces nonzero blocks on the initial live disk transfer. Sparse holes do not build credit for later bursts. The rate excludes headers, local scans and filesystem overhead, so it is not a physical device throughput limit. The controller includes the time spent pacing in the elapsed transfer and pre-copy timeout. Memory, later disk rounds and the final transfer always run unrestricted.

| Receipt field | Meaning |
| --- | --- |
| `memoryBytes` and `diskBytes` | Payload bytes before SSH and control framing |
| `payloadMs` | Elapsed memory stream plus time relaying changed disk block bodies |
| `serviceFloorMs` | For a project, the slowest predicted disk payload plus the slowest predicted memory transfer, using each service's own measured baseline rate |
| `deltaMs` | Maximum of measured payload time, time implied by aggregate baseline throughput and the per-service estimate |
| `transferMs` | End-to-end disk and memory transfer time, including scanning, synchronization and verification |
| `estimatedPauseMs` | Drain and fixed overhead reserves plus 1.25 times the sum of `deltaMs` and non-payload time (`transferMs - payloadMs`), rounded up |
| `decision` | `baseline`, `continue`, `cutover`, `timeout`, `round-limit`, `pressure`, `readiness-failed` or `stalled` |

A delta must meet **both** the transfer target and the total pause limit. `drainMs` covers the hold hook and the source probe. `overheadMs` covers checkpoint, mount changes, fencing, restore, any stopped-target barrier, target checks, journal sync and activation. The defaults are starting estimates. For an immediate return move cMotion raises each reserve to at least the corresponding observed cost of the previous successful crossing, when it used the same generation and staging mode. The estimate excludes transfer wall time and recovered activations, and expires after ten minutes.

cMotion checks again after readiness. Once the hold starts, elapsed time replaces the drain estimate. cMotion checks both after the source probe and after syncing the stop decision. The latest check records elapsed time in `downtime.beforeStopMs` and the adjusted total in `downtime.projectedMs`. If either check fails, recovery reopens the source. After stopping, cMotion must finish or recover safely even if a time target is missed.

`durationMs.holdToReady` ends at successful destination readiness. `durationMs.holdToActivate` measures the full pause through the durable ownership decision and the activation acknowledgement. It rounds up to whole milliseconds. `downtime.outcome` reports `preferred`, `within-limit` or `over-limit`. After an interrupted handoff, `downtime.recovered` marks a conservative wall-clock estimate through the successful retry. A backward clock step can leave the duration unknown. Collect request latency and gaps between completed client requests independently, including during pre-copy.

The [verification policy](compose.md#disk-verification) affects only post-write reads on the receiving host. The receiver verifies the payload before each disk write. A tracked transfer reuses a buffer for 64 KiB records. Per-service statistics include the elapsed time, payload time, bytes and independent reads. Within a project the elapsed transfer spans all parallel services. A baseline rate limit applies separately to each service stream.

The controller cancels after three rounds without at least 5% improvement in the more restrictive normalized timing constraint, or at either configured limit. The time limit is checked between rounds. The protocol permits 2–16 live rounds including the baseline. Progressive pacing defaults to 16 rounds and 300 seconds, giving the control loop time to respond. Explicit caps take precedence. Increasing a cap cannot solve a workload dirtying memory faster than it can be copied. Avoid running builds, snapshots or unrelated heavy I/O at the same time.

```sh
cmotion --target-delta-ms 35 move demo b
```

Command-line thresholds may only tighten the configured policy. Set `overheadMs` from representative measurements before requesting a shorter `maxPauseMs`. These are admission estimates. Once the source has stopped, the controller must finish safely or recover even if that takes longer than expected.

### Predicting the final delta

For each incremental pass cMotion measures the monotonic interval between the starts of consecutive disk passes and, separately, between consecutive pre-dumps. The controller uses the same start for parallel members of a layer. For a service with multiple mounts the disk interval covers the whole group. These are estimates of when data was sampled. Each service's changed bytes divided by that interval provide a rate. Repeated writes to one page can coalesce, and CRIU metadata contributes to the memory stream.

The forecast scales each service's measured bytes by the ratio of time until the expected stop to its observation interval. It caps the result at that service's stream size limit. Memory uses baseline elapsed throughput and disk uses baseline payload throughput. For a paced or empty disk baseline, use the current payload rate when available. The predicted cost of **additional** bytes above the measured pass is the largest such cost within each parallel layer. The two layer costs add. The forecast adds this growth to the delta and retains the measured scan, sync and reread cost before applying the pause margin. Shrinking predictions never relax admission.

Each `rounds[].forecast` contains per-service rates, predicted sizes, interval and horizon, the busiest service's percentage of measured throughput, and growth cost. With `forecastLeadMs = 0` the observations use elapsed time alone and do not change decisions. A positive value enforces the projections and adds the configured lead at round completion and after both workers finish parallel readiness.

When feedback is enabled, the live forecast also reserves `readyHooksMs` for the final application check and any lease release. cMotion estimates these from the previous boundary check and the time to dispatch the current progressive lease. This gives the controller a chance to take another live pass before the workers enter readiness. After the actual hooks complete, cMotion uses elapsed time plus the configured lead. After drain and probe it uses only elapsed time. It checks once more after persisting `stopping`. The drain consumes the pause budget once. `finalForecast` captures the latest estimate. The stored forecast includes the reserved drain time. Compare it with `holdToActivate` and check client queues independently.

Pacing starts after two consecutive above-target deltas with the same service and layer at or above 80% of measured copy throughput and less than a 5% reduction in changed bytes. cMotion reserves space for the first leased round and a following sample because dirtying is visible one pass later. A lone `paceDelayMs` retains the single-pass hook contract.

With `paceMaxDelayMs`, the controller journals each replacement before dispatch. It doubles the delay when the delta shrinks by 20% or less, or when dirtying still consumes at least 40% of a stream and the delta exceeds four times the target. For a shrinking delta within twice the target it can halve the delay when the budget has room for twice the measured transfer. Otherwise it keeps the current delay. Application headroom can lower the delay further. The delay remains bounded by 250 ms and each lease expires at ingress within 30 seconds. Three stagnant rounds at the ceiling can still trigger a stall. Time, capacity and round limits remain in force. The controller requests release on failure and requires release before holding traffic. Audit `rounds[].paceDelayMs`, `nextDelayMs`, `paceElapsedMs`, `feedback` and `pacing.released`.

The optional feedback hook runs before opening worker sessions (`preflightFeedback`), after preparation (`initialFeedback`), once per second during long passes and at each round boundary. The final boundary check runs after both hosts confirm readiness. cMotion records that reading in `beforeHold` and includes it in the round's peak. A failed worker check records `readiness-failed` and leaves ingress open. Feedback checks health, latency and outstanding requests. A pressure violation during a transfer is retained even if the application recovers before the next boundary. cMotion finishes the in-flight pass before cancelling. Missing or invalid feedback also prevents hold.

### One-way WAN pipeline

The [WAN lab](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/wan.md) uses a local source and one remote receiver. With `wanPipeline` enabled, the controller sends framed data without waiting for each receive acknowledgement. The receiver validates direction, round, capacity and the previous layer before reading the next stream. It exits on any error. Live memory completion drains both replies per stream before admission. Final restore and probe are queued only after all source sends have succeeded, fencing has been confirmed and the restoring decision has been synced. No restore can run ahead of receiver verification. The controller checks all replies and the configured health fingerprint before committing.

If the budget fails while the live controller still knows it never issued stop, it records `unholding` before reopening the source. Receiver cleanup follows activation. A retry of that phase probes the live owner and repeats activation and cleanup without replaying an old checkpoint. Recovery from an ambiguous `stopping` phase still discards the target before resuming the source.

### Final memory compression

An optional `compressFinalMemory` field in the worker handshake enables DEFLATE on final memory files. With the experimental WAN pipeline the controller also sends `compressLiveMemory` when compression is enabled. This extends the same checks to live memory deltas after the baseline. Both fields are omitted by default. A worker without support rejects the unknown field before reservation. Always deploy the same release at both ends. Baselines, disk blocks and the on-disk CRIU image chain use their existing formats.

Each negotiated memory file from 64 KiB through 8 MiB is eligible. The sender compresses one file at a time with the standard library's fastest DEFLATE setting, hashing the original bytes in the same pass. If the result saves less than one eighth, the sender rewinds and streams the original file. Small and large files stream directly. Each concurrent worker can need temporary memory for the encoded buffer and compressor.

Both relay and receiver charge the full original file length against the workload limit. A compressed record declares the smaller payload size in `deflatedBytes`. The receiver limits input to this frame, bounds decoded output by the original length, checks exact stream termination and verifies the SHA-256 digest over the reconstructed bytes. Invalid framing, expansion beyond the declaration, trailing bytes or a bad checksum abort staging. No decompressor runs in the controller. `bytes.memory-final` counts original bytes. With the option enabled, `bytes.memory-final-wire` counts payload bytes after encoding, excluding headers, checksums and SSH overhead. Admission gives no credit for possible compression.

### Preparing and stopping the source

With [explicit huge-page selection](operations.md#migration-tuning), the source checks the managed init process and its cgroup, holds a PID file descriptor and selects the configured mapping from [smaps](https://man7.org/linux/man-pages/man5/proc_pid_smaps.5.html). In parallel with receiver preparation it requests promotion in windows of up to 32 MiB. It checks capacity every GiB and checks a one-minute deadline between calls. A synchronous kernel call can overrun the deadline. Already fully backed mappings skip the advice. The worker rechecks identity, mapping and actual backing. Restoration can lose huge-page backing, so selection runs again on later moves. Host-wide THP settings remain unchanged.

Linux can [promote only part of a range](https://man7.org/linux/man-pages/man2/madvise.2.html) before reporting an allocation failure. For `ENOMEM` or `EAGAIN`, the worker may retry the affected window after 50 ms and 200 ms. These two retries are shared across the entire mapping and fit within the original deadline. Each retry requires a fresh check of the same process, mapping, cgroup and capacity. A changed mapping, a cgroup charge failure or an incomplete final measurement cancels the move. On failure the worker attempts to measure any partial promotion on the original mapping. The receipt records `retries` when nonzero. No transaction retry or traffic hold is involved.

Each worker starts a Docker wait request for its exact container ID before the final dump. A wait reply wakes the exit check. A bounded inspection loop covers lost or stale notifications. Unmount still requires the matching Docker identity, exited state, no running task and PID zero. The live worker pins that ID for subsequent fence checks. A separate pidfd watcher supplies optional process-exit telemetry.

The `sourceStop` entries are keyed by workload or `project.service`. Values are monotonic offsets from that worker's stop request. `dumpMs` marks completion of the runc command, `exitMs` marks observed process exit if available, `dockerMs` marks confirmed Docker exit and `unmountMs` marks completion of unmount checks. The process may exit before runc returns. Compare offsets within each member. Use `durationMs.stop` for overall wall time.

## Disk consistency

Each new generation has a private sparse fixed-size ext4 image. The controller never accepts an arbitrary source device or formats an operator-supplied path. A live baseline can race the writer. The authoritative pass occurs after the app has exited and the source filesystem is unmounted. No independent host writers, discard jobs, sidecars or other mounts are permitted.

All transfers are bounded by the declared sizes. The receiver validates offsets, sizes, ordered blocks and per-record SHA-256 digests. Each worker hashes each ordered group of 256 block digests, including a final partial group, then hashes the ordered group digests. A delta invalidates the cached manifest and only the affected groups. If no block changes, the receiver still compares the incoming manifest to its own cached digest. Both workers compute the entire manifest independently.

A zero block can be omitted from a fresh baseline. On Linux, baseline and full scans use `SEEK_DATA` and `SEEK_HOLE` to skip whole blocks in holes when their expected digest matches an all-zero block. Partial blocks and previously nonzero blocks are still read. This sends cleared blocks and detects missing data on the receiver. Unsupported filesystems fall back to reading the whole image.

During incremental full scans with readback enabled, the receiver records the holes before applying any writes. It rereads every incoming block after synchronization, including writes into those holes. For larger updates, up to four workers check disjoint slices of the ordered block list. The receiver waits for all results and refuses a mismatch or short read. Readback byte counts include only bytes actually read. The manifest still covers every logical block. To measure the combined sender and receiver work for an unchanged final pass on sparse and dense disks, run `go test ./internal/migration -run '^$' -bench '^BenchmarkFullDiskFinal$' -benchmem` on Linux.

The default `readback` policy synchronizes the receiver and checks staged content as described below. The [stream option](compose.md#disk-verification) omits only the destination reread.

- **full** uses loop devices and 1 MiB blocks. Subsequent receiver scans overlap source scans. Every block touched during a scan is reread after synchronization.
- **verify** inserts a [Linux dm-era](https://docs.kernel.org/admin-guide/device-mapper/era.html) mapping between ext4 and the private loop device. It uses 64 KiB blocks and still scans the full disk. It keeps a second set of hashes representing only blocks a selective scan would have visited. The final offline audit checks changes against both this set and the previous full pass. Earlier unreported changes can therefore still fail verification.
- **era** takes the same verified baseline. Before scanning it establishes an epoch and synchronizes the mounted filesystem. Each subsequent pass takes a metadata snapshot and checks the counter actually advanced. The [dirty report](https://github.com/jthornber/thin-provisioning-tools/blob/main/src/era/invalidate.rs) covers the starting era and all later writes visible in the snapshot. To move the start forward, cMotion first syncs the mounted filesystem, then scans and sends the current report. Only a successful pass can retire older changes. The new window includes the entire era observed **before** taking that snapshot. This overlap covers writes around the scan boundary. The final pass keeps the window unchanged and reads after unmount. It rescans this set and sends changed blocks. The scanner allocates buffers on demand, up to two 4 MiB windows for large passes. Empty passes need no payload buffers. The receiver checks the private file identity and modification time and rereads every changed block after synchronization. The remaining hashes rely on the last verified contents and exclusive access. Untracked external writes and silent storage corruption are outside this mode's fault model.

The metadata lives in a private tmpfs. A reboot loses the metadata. A new mount creates a new tracker, and a new migration always begins with a full baseline. The authoritative application disk persists independently. Tracking changes only the block copy path. It does not make an inconsistent application snapshot safe.

With era tracking, standalone and project receivers map their devices just after the verified baseline. Filesystems stay unmounted. Later writes and readback use the validated mapping, with both device and backing file synchronized. cMotion checks device identity again before admission and on each incremental pass.

On Linux, repeated exit checks compare the [mount IDs](https://man7.org/linux/man-pages/man5/proc_pid_fdinfo.5.html) of open directory and parent descriptors. Equal IDs establish that the directory is unmounted. Missing or different IDs still require the full mount-table check.

Once every source is stopped and unmounted, each worker snapshots the change trackers of its independent disks in parallel. The service sends its volumes in order, followed by its final memory layer. Diskless services can start sending memory immediately. All streams finish before the project-wide fence and restore. `durationMs.transfer-final` measures elapsed time across the pipeline. Each layer reports the longest service duration, so adding them double-counts overlap.

## Freezer and local paging

The [freezer timing patch](https://github.com/Blueteam-au/cMotion-testing/blob/main/nix/criu-freezer-poll.patch) checks a still-freezing cgroup v2 once after 1 ms before falling back to the regular polling interval. CRIU still requires the kernel to confirm that the cgroup is frozen.

Ordinary restore eagerly fills the destination process's address space. The optional path uses `userfaultfd` and a local `criu lazy-pages` service, with no remote page server. The worker verifies all image streams in RAM before launching the receiver. Traffic can be activated after readiness while the target fills untouched memory from its own staged files.

The [CRIU patch](https://github.com/Blueteam-au/cMotion-testing/blob/main/nix/criu-lazy-parents.patch) is pinned to 4.3.1. It carries CRIU's existing lazy eligibility decision into a parent reference, leaves eager-only mappings and stack pages alone, and completes an urgent local parent read once all fragments have been assembled. The Nix module scopes this build to the migration package and the named restore runtime. It does not replace the distribution's general-purpose CRIU.

The handler keeps mapping lengths in an unsigned machine word. Its transfer buffer is capped at CRIU's 4 MiB maximum background request, even for a contiguous 2 GiB mapping. Individual faults request one page. The handler checks the request length before reading.

A transient systemd unit owns the page handler across SSH disconnects. The runtime acknowledges its use. The worker checks its state before readiness and retains the checkpoint until the unit reports completion. Failure after activation is a real availability risk. Never stop the handler or delete staging files manually while an application may still fault pages. The default eager path remains available without this patch.

With local paging enabled, a Compose rollback can also fault pages from the source's own final checkpoint and its local parents. Every candidate must first be removed, including its page handler and data disks. Deleting the inactive target's tmpfs images can wait until the original owner is serving again. A repeated recovery probes any live source and preserves its page handler. A failed restore may abandon that handler only after confirming the old container is gone.

## Durable decision

1. The controller persists the pending move before reserving workers. Each journal update is written to a temporary file, synchronized, renamed and followed by a directory sync.
2. Before commitment, recovery first removes the matching receiver and its candidate disk. Only then can it resume the source. Uncertain fencing blocks recovery. A missing source checkpoint requires explicit approval for a cold start.
3. Ownership changes in the durable `committing` record **before** the activation request. Recovery at this point retries the selected destination even when the response was lost. It never sends writes back to a stale source.
4. A rollback similarly records `reverting` before activating the source. Recovery after an uncertain rollback acknowledgement probes the live source and does not replay old memory.
5. Cleanup retires the old source, keeps at most one retired disk per workload per node, waits for any page load to finish, and releases reservations. If cleanup is interrupted, recovery verifies the committed owner's health before continuing. The controller writes a per-transaction receipt and clears the active job.

This is a single-controller protocol for planned moves. It depends on one authoritative journal, trusted workers, no external container restarts and a handoff implementation that controls every writer. It has no quorum or automatic takeover. Never run a second controller from a stale backup.
