# Operating a managed pair

Use an isolated pair and a maintenance window for first qualification. The controller runs on node `a`, which can also host the service. Node `b` is a trusted SSH worker. The controller must remain reachable and its state must be durable. There is no second controller or automatic takeover.

## Eligibility

- Both hosts run the same pinned NixOS generation of the migration stack on compatible x86-64 CPUs. Match kernel, CPU features, Docker, containerd, runc, CRIU, image IDs, storage driver and cgroup settings. Pin package versions from `flake.lock`. Boot the selected kernel before testing.
- Use rootful Docker, runc, systemd cgroup v2 and the dedicated `c4-restore` runtime. The module enables Docker experimental features and adds CRIU to Docker's PATH. Installing Docker or an image alone never transfers process state.
- The single-service definition has one private TCP port, a side-effect-free HTTP readiness endpoint, a read-only root filesystem and at most one private ext4 volume. [Compose projects](compose.md) can use multiple services, named volumes and bind mounts with one ingress. The root of a newly formatted volume belongs to root. Arrange any required data ownership during application initialization. The volume is mounted `nodev,nosuid,noexec`. Pin every image by digest. Warm the images on both hosts before moves.
- The service must be able to drain all external I/O. Close backend sessions, outbound database connections and in-flight requests before the final checkpoint. Do not depend on an IP address, external file locks, a controlling terminal, shared mounts or devices. A stable client connection can terminate at an independent proxy. A socket directly connected to the container is outside this contract.
- The candidate briefly runs before activation for readiness checks. The ingress gate must control **all** writes and the application must not cause external side effects before activation. Work queues, schedulers and applications with independent writers need application-specific fencing first.
- Do not use a restart policy, external scheduler or systemd unit that can restart either app independently. Use only C4-Migrate to manage the service. A host reboot is a cold recovery and loses in-memory state.
- Use private IPv4 addresses, a trusted management network, host key verification, encrypted persistent storage, protected backups and swap-free staging. Treat workers, controller keys, the Docker API, hooks and checkpoint images as root-equivalent. Keep secrets out of JSON, command arguments, Nix expressions and the Nix store. The worker key is restricted to one command but a trusted controller can submit a restore image.
- Restrict both backend ports to the handoff system and the local worker. Verify Docker's actual port publishing and firewall behavior from an independent machine. The module deliberately opens no application ports. The permissive lab firewall is for isolated guests with external network filtering.

## Install

**Upgrading from the single-service release** requires updating both peers together to worker protocol 3. Finish any active transaction with its original binaries and configuration first. Check `c4-migrate status` for an empty `active` field, preserve the existing owner state, then update the two hosts. Validate both nodes and check the owner and destination before moving traffic. Plan a maintenance window if the new Docker configuration requires a daemon restart.

1. Pin this private repository at a reviewed commit in the host flake using authenticated Git access. Use the repository's locked nixpkgs for both machines, for example by making the host's `nixpkgs` input follow `c4-migrate/nixpkgs`. Keep the host's hardware configuration, SSH service and network policy in the host flake.
2. On the controller generate a dedicated Ed25519 key at `/var/lib/c4-migrate/ssh/worker`. Restrict the directory to 0700 and private file to 0600. Obtain B's verified Ed25519 host public key through the provisioning system. The example's `controllerPublicKey` is A's dedicated **public** key and `workerHostKey` is B's SSH host **public** key. Never put the private key in the flake.
3. Import the module and the example below for each node. Substitute the correct addresses and key files. The example workload is synthetic and intended for qualification. Provide a real handoff executable on A at the configured absolute path.

```nix
# In the host's nixosSystem modules list, with c4-migrate bound to the flake input
[
  c4-migrate.nixosModules.default
  (import (c4-migrate + "/examples/pair.nix") {
    node = "a"; # use "b" on the second node
    controllerAddress = "10.42.0.11";
    workerAddress = "10.42.0.12";
    controllerPublicKey = builtins.head (builtins.split "\n" (builtins.readFile ./controller.pub));
    workerHostKey = builtins.head (builtins.split "\n" (builtins.readFile ./worker-host.pub));
    hook = "/etc/c4-migrate/handoff";
    workloads = import (c4-migrate + "/examples/lab-workload.nix");
    stagingMiB = 4608;
    lazyRestore = false;
    volumeTracking = "full";
  })
]
```

4. Switch both systems with `nixos-rebuild switch` using the host flake. Docker runtime configuration changes may restart the daemon. Drain any existing workloads before changing it. Confirm `docker info` shows the runtime and `criu check` plus `criu check --feature mem_dirty_track` succeed. Enable key-only SSH for B via the host's configuration. The example uses `HostKeyAlias c4-b`, a dedicated identity, a forced command and a source-address restriction. Check the address B actually sees when using a tunnel or NAT.
5. Pre-pull the configured application and network holder images on **both** machines. The holder runs only `sleep infinity` with all capabilities dropped. It is pinned in `config.go`.

```sh
docker pull python@sha256:3ed2b2d6f92e4b4fce1ae0ea0e6759f05799626387ec288962e947565ab7d3dc
c4-migrate validate
```

6. Run `c4-migrate bootstrap demo a` only when intentionally creating the new service. Run `c4-migrate health demo` and `c4-migrate check demo b` before the first move. A move repeats the admission checks. Adding a workload with a unique name and unused port is supported. Use the offline procedure below for a new image or command. Changing a service's storage layout, port, peer map or controller requires a separate migration plan.

### Sizing

Use persistent space for the current image and a prior retired generation on each host, plus normal image, log and filesystem headroom. Reserve up to twice the declared raw capacity per workload per node. Physical free-space checks cannot prevent unrelated host writes. Set storage alerts before relying on sparse allocation. The private image is ext4 inside a file on the host. Avoid storage that does not support durable synchronization, loop devices or local locking.

The single staging tmpfs holds all live image layers and one final layer. Size it for actual memory plus accumulated dirty pages and at least one more complete pass. A conservative upper bound in MiB is `(maxRounds + 1) × (memoryMiB + 128)` plus tracking metadata. A smaller cap can safely cancel an unexpectedly dirty move. The 1 GiB test uses a 1,280 MiB container limit, 4,608 MiB of staging capacity, and 8 GiB guest RAM. Capacity does not reserve physical RAM. The target must also fit the restored process. Include unrelated services in the budget.

The 2 GiB test uses a 2,304 MiB container limit, 4,608 MiB of staging and 16 GiB guest RAM. With the baseline already staged the target still needs 4,992 MiB available for the process, a possible full final dump and a margin. Some 8 GiB guests failed this check. The check runs again before traffic is held.

For a project, add up all service limits and allow 128 MiB per service for each staging pass. Include **all** mounts when sizing persistent storage. The [large Compose test](compose-validation.md) used 152 GiB of staging, five restore slots and 256 GiB of host RAM on each side. RAM headroom inside each container also matters for startup writes and file cache. A [large incremental pre-dump](compose-validation.md#staging-limits-under-frequent-writes) can exhaust the final reserve. The source rechecks free space after each pre-dump and refuses the transfer if there is insufficient room.

### Opt-in performance settings

Enable only on a compatible, tested pair. Apply the same settings to both machines. The accelerated lab uses `lazyRestore = true` with the pinned CRIU patch and `volumeTracking = "era"`. First use `"verify"` to compare the tracker against actual changes under representative write load. Enabling tracking for an existing owner requires a maintenance stop and cold start. Changing between `"verify"` and `"era"` retains the same dm-era mapping. Stop services before switching Docker runtime configuration.

The [design notes](design.md) cover the data integrity assumptions and vMotion-style timing policy. Never mix releases or change the ingress hook partway through a job. The default timing policy admits estimates up to four seconds. Shorter service objectives require measuring the reserve and setting `migration.overheadMs` and `migration.maxPauseMs` appropriately. A low transfer target alone cannot guarantee a short outage.

Set `migration.stageStopped` in the controller JSON for an extra stop-and-verify step. In the Nix pair example set `migration.stageStopped = true;`. Use only for single-process services. Multiple threads are supported within that process. Qualify the exact runtime with the lab before enabling this mode. Include its additional checks in `overheadMs`. The controller sends `SIGCONT` itself. Never signal a staged receiver manually.

Disk readback defaults to enabled. For one migration, `c4-migrate --disk-verification stream move demo b` retains the transfer checksums and synchronization but omits an independent read of the destination. Use `--disk-verification readback` to explicitly restore that check for a move. The [verification guide](compose.md#disk-verification) explains the two settings, receipt counters and residual risks for both project and single-service moves.

## Handoff contract

A root-owned, executable local hook on the controller receives one JSON line on stdin and writes one acknowledgement on stdout. Keep the hook and its parent directories under root control. The controller checks file ownership and rejects group or world write permission before invocation. The eight-second timeout bounds each invocation. Use a much shorter internal timeout appropriate to the service budget. Diagnostics go to stderr. The maximum acknowledgement is 4 KiB. Unrecognized fields or a mismatched acknowledgement cause failure.

```json
{"version":1,"id":"0123456789abcdef0123456789abcdef","workload":"demo","event":"hold","source":"a","target":"b","node":"a","address":"10.42.0.11","port":8080}
```

```json
{"version":1,"id":"0123456789abcdef0123456789abcdef","event":"hold","node":"a","ok":true}
```

- `hold` must block or queue new requests and wait until all old backend requests and connections have drained. Return success only after confirming the gate. Reject unsafe drains. Keep the gate closed until activation and provision queue limits and client timeouts for the full interruption.
- `activate` must atomically select the specified `node` and release the queue. It can select the original source during rollback. Always use `node`, `address` and `port`. For actions on a single existing owner and bootstrap, `source` can be empty. Bootstrap can activate directly. `stop` intentionally holds until a later cold start.
- Each call must be safe to repeat with the same transaction, event and node. The proxy may have acted even if its acknowledgement was lost. Serialize effects and reject stale requests so that a delayed hook cannot undo a newer decision. On proxy restart start closed and reconcile through the controller.
- Never acknowledge based solely on accepting an asynchronous request. Verify the actual route or gate first. For a runnable development example see [the HAProxy lab](../tests/live/README.md). The project does not implement a production ingress or change NetBird.

## Daily use

Run all commands except validation on the configured controller as root. Any timing flags must precede `move`. Only one operation can own the pair. `status` is a read-only journal query and may run concurrently.

| Command | Purpose |
| --- | --- |
| `validate` | Parse configuration without Docker or a network connection |
| `status` | Read the recorded owners, intentionally stopped services, active job and last receipt |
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

The runtime stores `state.json` and receipts in `/var/lib/c4-migrate/controller`. The leader's reservation lives at `/var/lib/c4-migrate/worker/active.json` and additional project reservations live under `worker/member-<index>/`. RAM staging lives at `/run/c4-migrate/slot` for single services and `/run/c4-migrate/slot-<index>` for project services in lexical order starting at zero. Never remove a lock, receipt, mount or checkpoint as a recovery shortcut. Archive receipts off-host under the same access controls as the controller.

## Backup and maintenance

1. Verify a recent application backup. Run `c4-migrate stop demo SIGINT` for the Python lab. For other applications use the program's supported graceful shutdown signal, `SIGINT`, `SIGTERM` or omit it for the image default. The application is never forcibly killed by this command. If it ignores the signal, resolve its shutdown and use `recover`.
2. Confirm `.active` is absent, `.stopped.demo` is true and `.owners.demo` gives the expected node and generation. On that node check that the image is unmounted and unused. The current disk is `/var/lib/c4-migrate/worker/volumes/demo/<generation>.raw`. A `previous.raw` is a stale retired source and may lack acknowledged writes.
3. Copy the **offline** disk and corresponding controller state into encrypted backup storage. Check the copy with `e2fsck -fn` and perform an application-level restore rehearsal on isolated infrastructure. Do not run repair commands on the current disk. Fence lost machines and credentials before any disaster recovery.
4. Run `c4-migrate cold-start demo` and verify readiness, the production route and persisted application records. A cold start requires the original generation and refuses to create a replacement volume.

### Offline application update

The disk-backed service must be intentionally stopped. A crash or an unplanned exit does not authorize a definition change. Before switching NixOS configurations, render the next complete **controller** JSON to a separate file and prepare the corresponding worker configurations. Keep the original versions. Pin and pre-pull the new image on every host and qualify any data-format changes separately.

1. Use the old configuration to stop the service. Make and verify an offline backup as above.
2. Run `c4-migrate update demo /root/next.json` with the old configuration still active. The replacement may change the image, command, memory limit and readiness settings. It must preserve the controller, nodes, ingress hook, port, volume path and capacity. Update one managed service at a time.
3. The worker verifies both containers are stopped and the disk is detached. It removes only the old stopped containers. The controller updates the workload fingerprint in the same generation and keeps ingress closed. The command never starts the replacement. If interrupted, inspect `status`. With the old fingerprint still recorded, retry under the old configuration. With the new fingerprint recorded, continue with the new configuration. Absent stopped containers can be recreated by cold start.
4. Install the matching new configurations on the pair. Run `c4-migrate cold-start demo`, verify application data, then run `health demo` and `check demo b`. A cold start changes process memory. Application schema changes may be irreversible. Do not assume switching the old image back can undo them.

If the replacement exits before readiness, `recover` retries it with its current definition. To keep the disk offline and correct that definition instead, run `c4-migrate cancel-start <active-id>` with the exact pending maintenance start ID and current configuration. It requires a stopped, absent or unstarted application, repeats the hold, cleans up the failed containers and detaches the same disk. It leaves the replacement definition in the journal. Verify the data before applying another `update`. This operation cannot cancel a bootstrap, a transfer, recovery of a crashed service or a possible activation.

## Incident recovery

First read `c4-migrate status` and inspect both workers and the actual ingress state. Preserve logs and restore the exact configuration and connectivity. Never start either Docker container manually.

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

Before commitment the controller attempts automatic rollback. If either host cannot be fenced, recovery must remain blocked. If a reboot destroyed a required checkpoint, first try normal recovery. Only after confirming the owner is stopped and its disk is intact, authorize RAM loss by typing `c4-migrate recover-cold <active-id>` using the exact ID from `status`. The command follows the durable owner and cannot select a different node. Without an active job use `cold-start` for a stopped owner. A stale or missing controller journal requires offline incident response and reconciliation with both workers. Never bootstrap over it.

Inspect `journalctl -u docker.service`, the worker's stderr, and the `c4-migrate-pages-<id>.service` unit when local paging is enabled. Compose uses `c4-migrate-pages-<id>-<index>.service` for each member, including source restores during rollback. Preserve the page handler and staging on the serving host until release completes. Check disk and tmpfs capacity. Treat logs and memory images as sensitive. After recovery confirm the application is healthy, exactly one owner is serving, the active job is absent and the application data matches independent records.
