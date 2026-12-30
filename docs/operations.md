# Operating a managed pair

For Kubernetes-managed workloads, use the [native planner](../kubernetes/runtime/README.md) for read-only checks. The [experimental restore path](../kubernetes/runtime/architecture.md) has its own owner ledger, worker requirements and recovery boundaries. The host recovery steps below apply to registered Docker and Compose workloads.

Use an isolated pair and a maintenance window for first qualification. The controller runs on node `a`, which can also host the service. Node `b` is a trusted SSH worker. The controller must remain reachable and its state must be durable. There is no second controller or automatic takeover.

## Eligibility

- Use two x86-64 Linux hosts with matching kernel releases, CPU features, Docker, containerd, runc, CRIU, image IDs, storage driver and cgroup settings. Pin the same builds on both hosts. Boot the selected kernel before testing.
- Use rootful Docker with [experimental checkpoint support](https://docs.docker.com/reference/cli/docker/checkpoint/), Engine API v1.45, runc, systemd cgroup v2 and the dedicated `c4-restore` runtime. Make CRIU available to both the CLI and Docker. Preflight rejects runc 1.1 after a [restore into the wrong cgroup](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/linux-validation.md#debian-recovery) in the lab.
- Use ordinary TCP listeners. On kernels with Multipath TCP, install `nsenter` and an `ss` build supporting `-M`. See [Go servers and Multipath TCP](linux.md#go-servers-and-multipath-tcp) if a service fails this check.
- The single-service definition has one private TCP port, a side-effect-free HTTP readiness endpoint, a read-only root filesystem and at most one private ext4 volume. [Compose projects](compose.md) can use multiple services, named volumes and bind mounts with one ingress. The root of a newly formatted volume belongs to root. Arrange any required data ownership during application initialization. The volume is mounted `nodev,nosuid,noexec`. Pin every image by digest. Warm the images on both hosts before moves.
- The service must be able to drain all external I/O. Close backend sessions, outbound database connections and in-flight requests before the final checkpoint. Do not depend on an IP address, external file locks, a controlling terminal, shared mounts or devices. A stable client connection can terminate at an independent proxy. A socket directly connected to the container is outside this contract.
- The candidate briefly runs before activation for readiness checks. The ingress gate must control **all** writes and the application must not cause external side effects before activation. Work queues, schedulers and applications with independent writers need application-specific fencing first.
- Do not use a restart policy, external scheduler or systemd unit that can restart either app independently. Use only cMotion to manage the service. A host reboot is a cold recovery and loses in-memory state.
- Use private IPv4 addresses, a trusted management network, host key verification, encrypted persistent storage, protected backups and swap-free staging. Treat workers, controller keys, the Docker API, hooks and checkpoint images as root-equivalent. Keep secrets out of JSON, command arguments, Nix expressions and the Nix store. The worker key is restricted to one command but a trusted controller can submit a restore image.
- Restrict both backend ports to the handoff system and the local worker. Verify Docker's actual port publishing and firewall behavior from an independent machine. The NixOS module deliberately opens no application ports. The permissive lab firewall is for isolated guests with external network filtering.

## Install

Install the same cMotion build on both hosts. The CLI reads `/etc/c4-migrate/config.json` by default.

1. Follow the [Linux setup guide](linux.md) or the [NixOS installation guide](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/nixos.md) for the runtime, staging mount and pair configuration.
2. Configure the restricted SSH worker, pin the host key, install the [traffic hook](#handoff-contract) and pre-pull both the network holder and application images. The holder image is pinned in [`config.go`](../internal/migration/config.go).
3. Check `docker info`, `criu check`, `criu check --feature mem_dirty_track` and `cmotion validate` on both machines.

### Start the demo

The [example workload](https://github.com/Blueteam-au/cMotion-testing/blob/main/examples/lab-workload.nix) runs a synthetic HTTP service on a private network. **Bootstrap creates a new service with a blank volume.** Existing Docker data requires a separate import.

After [installation](#install), run these commands as root on the controller.

```sh
cmotion bootstrap demo a
cmotion health demo
```

See [daily use](#daily-use) for the commands to check, move and monitor the service.

Give each additional workload a unique name and unused port. Use the [offline update procedure](#offline-application-update) for a new image or command. Changes to a service’s storage layout, port, peer map or controller require separate planning.

### Sizing

Use persistent space for the current image and a prior retired generation on each host, plus normal image, log and filesystem headroom. Reserve up to twice the declared raw capacity per workload per node. Physical free-space checks cannot prevent unrelated host writes. Set storage alerts before relying on sparse allocation. The private image is ext4 inside a file on the host. Avoid storage that does not support durable synchronization, loop devices or local locking.

The single staging tmpfs holds all live image layers and one final layer. Size it for actual memory plus accumulated dirty pages and at least one more complete pass. A conservative upper bound in MiB is `(maxRounds + 1) × (memoryMiB + 128)` plus tracking metadata. A smaller cap can safely cancel an unexpectedly dirty move. The 1 GiB test uses a 1,280 MiB container limit, 4,608 MiB of staging capacity, and 8 GiB guest RAM. Capacity does not reserve physical RAM. The target must also fit the restored process. Include unrelated services in the budget.

The 2 GiB test uses a 2,304 MiB container limit, 4,608 MiB of staging and 16 GiB guest RAM. With the baseline already staged the target still needs 4,992 MiB available for the process, a possible full final dump and a margin. Some 8 GiB guests failed this check. The check runs again before traffic is held.

For a project, add up all service limits and allow 128 MiB per service for each staging pass. Include **all** mounts when sizing persistent storage. The [large Compose test](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/compose-validation.md) used 152 GiB of staging, five restore slots and 256 GiB of host RAM on each side. RAM headroom inside each container also matters for startup writes and file cache. A [large incremental pre-dump](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/compose-validation.md#staging-limits-under-frequent-writes) can exhaust the final reserve. The source rechecks free space after each pre-dump and refuses the transfer if there is insufficient room.

### Opt-in performance settings

Apply the same settings to both machines. The [Linux paging experiment](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/linux.md#optional-local-paging) uses a patched CRIU build with full disk scanning. The NixOS lab can also enable `lazyRestore = true` with `volumeTracking = "era"`. First use `"verify"` to compare the tracker against actual changes under representative write load. Enabling tracking for an existing owner requires a maintenance stop and cold start. Changing between `"verify"` and `"era"` retains the same dm-era mapping. Stop services before switching Docker runtime configuration.

The [design notes](design.md) cover the data integrity assumptions and [vMotion-inspired timing policy](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/vmotion.md). Never mix releases or change the ingress hook partway through a job. The default policy prefers 500 ms from the start of the hold through activation acknowledgement and refuses estimates above 999 ms. Check `last.durationMs.holdToActivate` and the client trace for actual interruptions. Measure `drainMs` and `overheadMs` under realistic load before relying on these settings. Preserve time for the journal and activation. An admission estimate cannot guarantee the result.

Migration policy is outside the workload fingerprint. Select a [timing profile](design.md#convergence) in configuration or run `cmotion --profile balanced move demo b`. Use `ultra-low-latency` when an estimate over 500 ms must be refused.

Set `migration.stageStopped` in the controller JSON for an extra stop-and-verify step. Use only for single-process services. Multiple threads are supported within that process. Qualify the exact runtime with the lab before enabling this mode. Include its additional checks in `overheadMs`. The controller sends `SIGCONT` itself. Never signal a staged receiver manually.

Disk readback defaults to enabled. For one migration, `cmotion --disk-verification stream move demo b` retains the transfer checksums and synchronization but omits an independent read of the destination. Use `--disk-verification readback` to explicitly restore that check for a move. The [verification guide](compose.md#disk-verification) explains the two settings, receipt counters and residual risks for both project and single-service moves.

### Migration tuning

If requests slow down during the first disk copy, measure storage pressure alongside client latency. Set `"baselineDiskMiBps": 64` in `migration` to try the [Fedora experiment](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/linux-validation.md#disk-pressure). The [limiter](design.md#convergence) paces nonzero bytes on the first disk pass. Memory and later passes run at full speed. Zero or an omitted value leaves the baseline unrestricted. Allow enough time for the longer first pass.

On a bandwidth-limited link, try `"compressFinalMemory": true` in `migration` on both hosts. Compare `bytes.memory-final-wire` to `bytes.memory-final`, and compare the actual `durationMs.transfer-final` and client gaps in both directions. [Final memory compression](design.md#final-memory-compression) is disabled by default. It costs CPU and temporary memory during the hold. On a fast link or with incompressible data it can slow the move. Recheck the link and the actual workload before enabling it routinely.

For a disposable, one-way WAN pilot see the [two-region lab](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/wan.md). The experimental `migration.wanPipeline` option defaults to false. It requires a single container on the controller host and ordinary restore. Disable it before a return move. A remote source has different fencing and drain costs. Configure both workers from the same build. With `compressFinalMemory` enabled, the pipeline also compresses eligible non-baseline live memory images and records their payloads as `bytes.memory-N-wire`. The other transfer modes are unchanged.

The receiver processes the disk, memory, restore and probe requests in order. The controller can send the next request while replies are in flight. It waits for all verification replies before live admission or commit. Disk send timing ends before receiver verification. Live memory timing includes the remaining wait for both streams. On the final pass, `durationMs.receiverTail` is the remaining wait for receiver acknowledgements after the restore and probe requests are queued. It is included once in `transfer-final`. Use the full hold and client traces to judge the result.

For a measured example, the [850 Mbit/s write-heavy trials](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/subsecond-validation.md#convergence-at-850-mbits) used the controls below without huge-page selection, plus `"profile": "maintenance"`, `"targetDeltaMs": 300`, `"overheadMs": 475` and `"compressFinalMemory": true`. The total ceiling stayed at 999 ms. The two moves spent more than five minutes copying live data, beyond the progressive default of 300 seconds. Set `maxSeconds` to cover the live passes your link can support. It is independent of `maxPauseMs`. During pacing this sequential writer's throughput fell by about 80%. Check whether the application can tolerate that reduction before using this setting.

The optional controls below are disabled by default. Add the applicable fields inside the existing `migration` object. This example targets the [huge Compose lab](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/compose.md#combined-migration-policy). Its values are starting points for measurement. Only the named services receive memory advice. Forecast enforcement, pacing and the guard apply to all live moves under this controller policy.

```json
{
  "migration": {
    "stageStopped": true,
    "forecastLeadMs": 75,
    "profile": "availability",
    "maxRounds": 16,
    "maxSeconds": 1200,
    "paceDelayMs": 50,
    "paceMaxDelayMs": 250,
    "paceLeaseMs": 30000,
    "maxLatencyMs": 350,
    "maxInFlight": 32,
    "autoRecover": true,
    "hugePageMiB": {
      "huge.alpha": 16384, "huge.bravo": 16384,
      "huge.charlie": 16384, "huge.delta": 16384
    }
  }
}
```

- **Forecasts.** Start with `forecastLeadMs` omitted or zero. Compare `last.finalForecast` with `last.bytes`, `last.durationMs` and client traces. Set 1–60,000 ms to allow for additional write time before the source stops and enforce the projected transfer and pause budgets. Start with measured drain and probe time. cMotion recalculates after readiness and again using actual elapsed time after draining. See [forecast details](design.md#predicting-the-final-delta).
- **Pacing.** Enable `paceDelayMs` only with a compatible [handoff hook](#handoff-contract). Choose 1–250 ms per incoming write. A single `paceDelayMs` enables one paced pass. Add `paceMaxDelayMs` at or above the initial delay to enable progressive pacing, up to 250 ms. The default lease is 5,000 ms. A custom `paceLeaseMs` must be 100–30,000 ms and at least the largest delay. cMotion skips pacing unless the budget has room for both a paced round and a subsequent sample. Measure latency and throughput throughout the job. This control cannot solve an allocator dirtying untouched mappings, insufficient staging space or autonomous background writes.
- **Application feedback.** Progressive pacing requires `observe`. Set either `maxLatencyMs` or `maxInFlight` to request the same health checks without progressive pacing. The other threshold defaults to 350 ms or 32 outstanding requests. The latency limit must exceed the largest delay and stay below 1,000 ms. In-flight limits range from 1 to 65,535. A delayed request still adds to client latency. Check that pacing actually reduces incoming writes for this application. Clients that submit on a fixed schedule can continue building a queue.
- **Huge pages.** Set `hugePageMiB` on both hosts. Use a workload name for a single container or `project.service` for Compose. Each value specifies the exact size of **one** stable application mapping, in whole multiples of 2 MiB within the container limit. The application must opt that mapping into `MADV_HUGEPAGE` and keep its address range stable during preparation. cMotion requires a fully resident, aligned, private anonymous mapping. A missing or ambiguous mapping fails preflight. Never select mutable allocator arenas. Verify the kernel and worker permissions for [process_madvise](https://man7.org/linux/man-pages/man2/process_madvise.2.html) and [MADV_COLLAPSE](https://man7.org/linux/man-pages/man2/madvise.2.html). The read-only `check` cannot guarantee successful promotion. Memory compaction can consume bandwidth and cause application latency. Any failed or incomplete preparation cancels before ingress hold. Previous promotions can remain in place.
- **Recovery.** Set `autoRecover` only after validating the local systemd service, SSH access and hook behavior described below.

### Controller recovery guard

With `autoRecover = true`, a live move starts a transient systemd service on the same controller after successful checks. The move requires a readiness acknowledgement before reserving workers. The service waits for the controller lock. A paused or hung controller retains that lock. On normal completion the service exits without contacting either host.

After controller process death or an unresolved exit, the guard acquires the lock, reloads the journal and checks the exact job, policy opt-in, hook path and workload identity. It follows the same durable decision as `recover`. It retries busy worker handshakes with bounded backoff under a three-minute recovery context. It never authorizes RAM loss, chooses a new owner or runs on a second host. A host reboot loses the transient service. Guard failure, a lost checkpoint or an unreachable peer may still require manual recovery.

The guard runs as root under systemd with the packaged runtime paths. Configure SSH keys, known hosts and hooks for non-interactive operation without a login shell or agent. On a guarded job the hook inherits the controller lock on descriptor 3. Keep it open for the synchronous hook invocation and close it in any long-lived child. A leaked descriptor delays recovery. The hook must enforce its own timeout even if its parent dies.

Inspect `cmotion status` and `journalctl -u c4-migrate-guard-<id>.service`. The receipt carries `guardPhase` and `durationMs.guardConnect` after successful guarded recovery. If the job remains active when the guard exits, follow [incident recovery](#incident-recovery). A CLI error alone does not establish the final owner.

## Handoff contract

A root-owned, executable local hook on the controller receives one JSON line on stdin and writes one acknowledgement on stdout. Keep the hook and its parent directories under root control. The controller checks file ownership and rejects group or world write permission before invocation. The timeout is one second for observation and eight seconds for other hooks. Use a much shorter internal timeout appropriate to the service budget. Diagnostics go to stderr. The maximum acknowledgement is 4 KiB. Unrecognized fields or a mismatched acknowledgement cause failure.

```json
{"version":1,"id":"0123456789abcdef0123456789abcdef","workload":"demo","event":"hold","source":"a","target":"b","node":"a","address":"10.42.0.11","port":8080}
```

```json
{"version":1,"id":"0123456789abcdef0123456789abcdef","event":"hold","node":"a","ok":true}
```

- `hold` must block or queue new requests and wait until all old backend requests and connections have drained. Return success only after confirming the gate. Reject unsafe drains. Keep the gate closed until activation and provision queue limits and client timeouts for the full interruption.
- `activate` must atomically select the specified `node` and release the queue. It can select the original source during rollback. Always use `node`, `address` and `port`. For actions on a single existing owner and bootstrap, `source` can be empty. Bootstrap can activate directly. `stop` intentionally holds until a later cold start.
- `observe` adds `healthPath` for the source or published service and `maxInFlight` for its concurrency limit. When the queue alone exceeds the limit, report an unhealthy source and the measured backlog immediately. Confirm the route, check application health and return the standard acknowledgement plus `healthy` (boolean), `latencyMs` and `inFlight` (nonnegative integers). The lab combines a fresh HTTP probe with the backend session and queue counts. It takes the larger of the probe duration and the [HAProxy average session time](https://docs.haproxy.org/3.2/management.html#9.1). The client trace independently checks tail latency.
- `pace` adds `delayMs` and `leaseMs`. Delay new writes on the source only while the lease is live. Expiry must work independently of cMotion. Recheck the current route after waiting. `unpace` clears the delay for that job, including for requests already waiting. Otherwise a client can pay the entire write delay plus the cutover. The lab proxy rechecks every 10 ms and never extends a request's original deadline. A move needs a confirmed release before holding traffic. Recovery can repeat `unpace`.
- In single-pass mode, use the usual acknowledgement. In progressive mode both calls also carry a positive `round`. Echo that number in both acknowledgements and the installed `delayMs` in the `pace` acknowledgement. A later round replaces the old lease. Reject stale or conflicting updates. Retries for the same job and round must never extend expiry or revive a released lease. If a replacement reply is lost, release for that round must also clear any earlier lease for the same job.
- Each call must be safe to repeat with the same transaction, event and node. The proxy may have acted even if its acknowledgement was lost. Serialize effects and reject stale requests so that a delayed hook cannot undo a newer decision. On proxy restart start closed and reconcile through the controller.
- Never acknowledge based solely on accepting an asynchronous request. Verify the actual route or gate first. For a runnable development example see [the HAProxy lab](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/README.md). The project does not implement a production ingress or change NetBird.

## Daily use

Run all commands except validation on the configured controller as root. Put flags before the command. Both `check` and `move` accept `--profile` and `--max-pause-ms`. Use the same values for both to preflight the requested budget. Only `move` accepts `--target-delta-ms` and `--disk-verification`. Only one operation can own the pair. The read-only queries `status` and `receipt` may run concurrently.

| Command | Purpose |
| --- | --- |
| `validate` | Parse configuration without Docker or a network connection |
| `status` | Read the recorded owners, intentionally stopped services, active job and last receipt |
| `receipt ID` | Read a completed receipt by its 32-character transaction ID, or JSON `null` when absent. Active transactions return an error |
| `health demo` | Check the recorded owner's labels, topology, volume, process, cgroup and readiness |
| `route demo` | Reapply the ingress route for a verified owner after a proxy restart |
| `check demo b` | Check compatibility, resources and admission to B while the source keeps serving |
| `move demo b` | Perform a planned live move to B |
| `stop demo SIGINT` | Hold ingress, ask the service to exit, stop the network holder and unmount for maintenance |
| `update demo NEXT_JSON` | Adopt a revised definition for the stopped service on the same disk |
| `cancel-start ID` | Return a failed maintenance start to offline after verifying the application is absent or stopped |
| `cold-start demo` | Start a stopped owner using its current generation, with new memory |
| `recover` | Reconcile the active job from the durable decision |
| `recover-cold ID` | Authorize loss of RAM for the stopped recorded owner during a blocked recovery |

A successful `check` verifies prerequisites. During `move`, cMotion repeats those checks and measures whether the remaining work fits the [pause budget](design.md#convergence). It writes progress to stderr and the result to stdout. Use `jq` to inspect the last attempt.

```sh
cmotion status | jq '.last | {phase, policy, rounds, finalForecast, downtime, durationMs, bytes}'
```

The runtime stores `state.json` and receipts in `/var/lib/c4-migrate/controller`. The leader's reservation lives at `/var/lib/c4-migrate/worker/active.json` and additional project reservations live under `worker/member-<index>/`. RAM staging lives at `/run/c4-migrate/slot` for single services and `/run/c4-migrate/slot-<index>` for project services in lexical order starting at zero. Never remove a lock, receipt, mount or checkpoint as a recovery shortcut. Archive receipts off-host under the same access controls as the controller.

### Queued requests

The [Kubernetes operator](../kubernetes/README.md) uses two optional flags before the command. `--if-owner NODE/GENERATION` restricts `check` or `move` to an exact recorded source under the controller lock. A guarded `move` also accepts `--transaction-id ID` to correlate a request with its receipt. Supply a fresh 32-character lowercase hexadecimal ID. The controller rejects IDs already present as owners, the last decision or retained receipts. Keep the receipts available for reconciliation. After an uncertain result, inspect `status` and `receipt ID` before taking further action.

An invalid pause budget on a guarded request returns a nonzero exit code and the JSON reason `PauseBudgetUnavailable` on standard output. Full diagnostics go to standard error. Check the host reserves and recent timing history before retrying.

## Backup and maintenance

1. Verify a recent application backup. Run `cmotion stop demo SIGINT` for the Python lab. For other applications use the program's supported graceful shutdown signal, `SIGINT`, `SIGTERM` or omit it for the image default. The application is never forcibly killed by this command. If it ignores the signal, resolve its shutdown and use `recover`.
2. Confirm `.active` is absent, `.stopped.demo` is true and `.owners.demo` gives the expected node and generation. On that node check that the image is unmounted and unused. The current disk is `/var/lib/c4-migrate/worker/volumes/demo/<generation>.raw`. A `previous.raw` is a stale retired source and may lack acknowledged writes.
3. Copy the **offline** disk and corresponding controller state into encrypted backup storage. Check the copy with `e2fsck -fn` and perform an application-level restore rehearsal on isolated infrastructure. Do not run repair commands on the current disk. Fence lost machines and credentials before any disaster recovery.
4. Run `cmotion cold-start demo` and verify readiness, the production route and persisted application records. A cold start requires the original generation and refuses to create a replacement volume.

### Offline application update

The disk-backed service must be intentionally stopped. A crash or an unplanned exit does not authorize a definition change. Before switching configurations, render the next complete **controller** JSON to a separate file and prepare the corresponding worker configurations. Keep the original versions. Pin and pre-pull the new image on every host and qualify any data-format changes separately.

1. Use the old configuration to stop the service. Make and verify an offline backup as above.
2. Run `cmotion update demo /root/next.json` with the old configuration still active. The replacement may change the image, command, memory limit and readiness settings. It must preserve the controller, nodes, ingress hook, port, volume path and capacity. Update one managed service at a time.
3. The worker verifies both containers are stopped and the disk is detached. It removes only the old stopped containers. The controller updates the workload fingerprint in the same generation and keeps ingress closed. The command never starts the replacement. If interrupted, inspect `status`. With the old fingerprint still recorded, retry under the old configuration. With the new fingerprint recorded, continue with the new configuration. Absent stopped containers can be recreated by cold start.
4. Install the matching new configurations on the pair. Run `cmotion cold-start demo`, verify application data, then run `health demo` and `check demo b`. A cold start changes process memory. Application schema changes may be irreversible. Do not assume switching the old image back can undo them.

If the replacement exits before readiness, `recover` retries it with its current definition. To keep the disk offline and correct that definition instead, run `cmotion cancel-start <active-id>` with the exact pending maintenance start ID and current configuration. It requires a stopped, absent or unstarted application, repeats the hold, cleans up the failed containers and detaches the same disk. It leaves the replacement definition in the journal. Verify the data before applying another `update`. This operation cannot cancel a bootstrap, a transfer, recovery of a crashed service or a possible activation.

## Incident recovery

First read `cmotion status` and inspect both workers and the actual ingress state. Preserve logs and restore the exact configuration and connectivity. Never start either Docker container manually.

| Durable phase | Recovery action |
| --- | --- |
| `starting` or `stopping-owner` | Resolve the application, mount or hook issue and run `recover`. The same generation is reused. |
| `cancelling-start` | `recover` finishes the authorized return to offline without attempting another start. |
| `preparing` | Clean the candidate and release the source. Ingress has not been held. |
| `holding`, `stopping`, `stopped`, `restoring` or `staged` | Fence the candidate before resuming the original owner. Wait for worker locks to clear and use `recover`. |
| `reverting` | Probe and reactivate the original owner. Never replay a stale checkpoint after possible writes. |
| `committing` | The target owns the service, including when the acknowledgement was lost. Re-probe and activate it with `recover`. |
| `cleaning` | `recover` rechecks the committed owner before completing retirement and staging cleanup. If that owner has exited and lost its RAM, use the explicit cold procedure below. Never roll back. |
| `cold-rollback` or `cold-commit` | A cold recovery was already authorized. Run `recover` to finish it. |

Before commitment the controller attempts automatic rollback. If either host cannot be fenced, recovery must remain blocked. If a reboot destroyed a required checkpoint, first try normal recovery. Only after confirming the owner is stopped and its disk is intact, authorize RAM loss by typing `cmotion recover-cold <active-id>` using the exact ID from `status`. The command follows the durable owner and cannot select a different node. Without an active job use `cold-start` for a stopped owner. A stale or missing controller journal requires offline incident response and reconciliation with both workers. Never bootstrap over it.

Inspect `journalctl -u docker.service`, the worker's stderr, and the `c4-migrate-pages-<id>.service` unit when local paging is enabled. Compose uses `c4-migrate-pages-<id>-<index>.service` for each member, including source restores during rollback. Preserve the page handler and staging on the serving host until release completes. Check disk and tmpfs capacity. Treat logs and memory images as sensitive. After recovery confirm the application is healthy, exactly one owner is serving, the active job is absent and the application data matches independent records.
