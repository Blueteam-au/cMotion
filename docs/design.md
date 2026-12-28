# Implementation and timing

## What can be staged

The controller runs locally on one of the nodes. It starts a local worker and an SSH worker for a two-host move. Each worker has an exclusive file lock and a durable transaction reservation. The two workers compare executable hashes for the worker, CRIU and runc to detect mismatched patches even when upstream version strings agree. No checkpoint, application data or SSH credential passes through a third-party service.

Docker owns the containers. A small pinned network holder publishes the service on the node's private address, and the application uses that network namespace. The holder remains outside the checkpoint. The target holder runs during pre-copy. Docker creates the target application with the correct mounts, limits and a restore-only entrypoint. A normal process launch would fail, preventing a silent cold start.

The controller uses `runc checkpoint --pre-dump` with relative parent references. The source keeps sibling directories and the receiver moves the previous verified tree under each new `parent`. One rename extends the chain without copying old layers again. Only a final checkpoint contains enough state to restore the complete process tree, including registers, open file descriptions and socket state. A running source may still change that state.

CRIU supports [stopping a restored process before execution](https://github.com/checkpoint-restore/criu/blob/criu-dev/Documentation/criu.txt) with `restore --leave-stopped` and a `pre-resume` hook. A restored process cannot consume later pre-dumps as live patches through this interface. C4 stages the images and Docker resources while the source runs, then restores from the final image.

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
    "baselineDiskMiBps": 0,
    "targetDeltaMs": 50,
    "maxPauseMs": 4000,
    "overheadMs": 1700,
    "maxRounds": 8,
    "maxSeconds": 120
  }
}
```

Round zero is a complete baseline. Each subsequent round transfers disk changes, takes a memory pre-dump and sends only the new memory layer. Live passes can briefly interrupt the process. The client harness measures across those passes as well as the final cutover.

If the first copy competes with application storage, set `baselineDiskMiBps` to an integer number of MiB/s. Zero leaves it unrestricted. The source paces nonzero blocks on the initial live disk transfer. Sparse holes do not build credit for later bursts. The rate excludes headers, local scans and filesystem overhead, so it is not a physical device throughput limit. The controller includes the time spent pacing in the elapsed transfer and pre-copy timeout. Memory, later disk rounds and the final transfer always run unrestricted.

| Receipt field | Meaning |
| --- | --- |
| `memoryBytes` and `diskBytes` | Payload bytes before SSH and control framing |
| `payloadMs` | Elapsed memory stream plus time relaying changed disk block bodies |
| `deltaMs` | The larger of measured payload time and the time implied by baseline payload throughput at the new combined size |
| `transferMs` | End-to-end disk and memory transfer time, including scanning, synchronization and verification |
| `estimatedPauseMs` | Configured overhead plus 1.25 times the larger of `transferMs` and `deltaMs`, rounded up |
| `decision` | `baseline`, `continue`, `cutover`, `timeout`, `round-limit` or `stalled` |

A delta must meet **both** the transfer target and the estimated pause limit. The fixed reserve covers final checkpoint, mount changes, restore, probes, hook overhead and a margin for workload variation. Budget the actual ingress drain separately. A second check adds elapsed hold and probe time to the estimate before the source is stopped. Inspect measured `durationMs.holdToReady` and `durationMs.activate`, and also collect client-side timings. Queues and application latency can extend the observed gap.

The controller cancels after three rounds without at least 5% improvement in the more restrictive normalized timing constraint, or at either configured limit. The time limit is checked between rounds. The protocol permits 2–16 live rounds including the baseline. Increasing a cap cannot solve a workload dirtying memory faster than it can be copied. Avoid running builds, snapshots or unrelated heavy I/O at the same time.

```sh
c4-migrate --target-delta-ms 35 move demo b
```

Command-line thresholds may only tighten the configured policy. Set `overheadMs` from representative measurements before requesting a shorter `maxPauseMs`. These are admission estimates. Once the source has stopped, the controller must finish safely or recover even if that takes longer than expected.

## Disk consistency

Each new generation has a private sparse fixed-size ext4 image. The controller never accepts an arbitrary source device or formats an operator-supplied path. A live baseline can race the writer. The authoritative pass occurs after the app has exited and the source filesystem is unmounted. No independent host writers, discard jobs, sidecars or other mounts are permitted.

All transfers are bounded by the declared sizes. The receiver validates offsets, sizes, ordered blocks and per-record SHA-256 digests. The two workers compare a manifest over the ordered block hashes. A zero block can be omitted from a fresh baseline. Clearing previously nonzero bytes requires sending the cleared block. The receiver synchronizes the file and reads back the entire baseline.

- **full** uses loop devices and 1 MiB blocks. Subsequent receiver scans overlap source scans. Every block touched during a scan is reread after synchronization.
- **verify** inserts a [Linux dm-era](https://docs.kernel.org/admin-guide/device-mapper/era.html) mapping between ext4 and the private loop device. It uses 64 KiB blocks and still scans the full disk. At final transfer it checks changes relative to both the original baseline and the previous pass against the reported dirty set.
- **era** takes the same verified baseline. Before scanning it establishes an epoch and synchronizes the mounted filesystem. Each subsequent pass queries a metadata snapshot for the cumulative set written since that epoch. It rescans this set and sends changed blocks. The receiver checks the private file identity and modification time and rereads every changed block after synchronization. The remaining hashes rely on the last verified contents and exclusive access. Untracked external writes and silent storage corruption are outside this mode's fault model.

The metadata lives in a private tmpfs. A reboot loses the metadata. A new mount creates a new tracker, and a new migration always begins with a full baseline. The authoritative application disk persists independently. Tracking changes only the block copy path. It does not make an inconsistent application snapshot safe.

## Local paging

Ordinary restore eagerly fills the destination process's address space. The optional path uses `userfaultfd` and a local `criu lazy-pages` service, with no remote page server. The worker verifies all image streams in RAM before launching the receiver. Traffic can be activated after readiness while the target fills untouched memory from its own staged files.

The [CRIU patch](../nix/criu-lazy-parents.patch) is pinned to 4.3.1. It carries CRIU's existing lazy eligibility decision into a parent reference, leaves eager-only mappings and stack pages alone, and completes an urgent local parent read once all fragments have been assembled. The Nix module scopes this build to the migration package and the named restore runtime. It does not replace the distribution's general-purpose CRIU.

The handler keeps mapping lengths in an unsigned machine word. Its transfer buffer is capped at CRIU's 4 MiB maximum background request, even for a contiguous 2 GiB mapping. Individual faults request one page. The handler checks the request length before reading.

A transient systemd unit owns the page handler across SSH disconnects. The runtime acknowledges its use. The worker checks its state before readiness and retains the checkpoint until the unit reports completion. Failure after activation is a real availability risk. Never stop the handler or delete staging files manually while an application may still fault pages. The default eager path remains available without this patch.

## Durable decision

1. The controller persists the pending move before reserving workers. Each journal update is written to a temporary file, synchronized, renamed and followed by a directory sync.
2. Before commitment, recovery first removes the matching receiver and its candidate disk. Only then can it resume the source. Uncertain fencing blocks recovery. A missing source checkpoint requires explicit approval for a cold start.
3. Ownership changes in the durable `committing` record **before** the activation request. Recovery at this point retries the selected destination even when the response was lost. It never sends writes back to a stale source.
4. A rollback similarly records `reverting` before activating the source. Recovery after an uncertain rollback acknowledgement probes the live source and does not replay old memory.
5. Cleanup retires the old source, keeps at most one retired disk per workload per node, waits for any page load to finish, and releases reservations. If cleanup is interrupted, recovery verifies the committed owner's health before continuing. The controller writes a per-transaction receipt and clears the active job.

This is a single-controller protocol for planned moves. It depends on one authoritative journal, trusted workers, no external container restarts and a handoff implementation that controls every writer. It has no quorum or automatic takeover. Never run a second controller from a stale backup.
