# C4-Migrate

Move a running Docker HTTP service and its persistent volume between compatible NixOS hosts. A single controller coordinates CRIU, Docker, ext4 and an external traffic handoff. Memory and disk changes move together until the predicted interruption fits the configured budget.

**Scope** — planned maintenance of managed, single-writer services on trusted machines. The project is a release candidate for controlled pilots. Qualify the exact service, storage, host pair and ingress before scheduling a production move. Docker classifies [checkpoint and restore as experimental](https://docs.docker.com/reference/cli/docker/checkpoint/).

## How it works

1. Verify the owner, both workers, pinned images, kernel, CPU, runtime, memory and disk space. Prepare a fresh network namespace, stopped receiver and private volume.
2. Copy a baseline while the service runs. Repeat CRIU pre-dumps and disk deltas. Measure the combined transfer time and estimate the whole pause after each round. Cancel before holding requests if convergence stalls, time runs out or there is insufficient room for a final checkpoint.
3. Ask the ingress hook to hold requests and drain existing backend work. Check the remaining pause budget. Take the final checkpoint, confirm exit, unmount the source volume, transfer and verify the remaining changes.
4. Restore on the target. Optionally verify the restored process is stopped, recheck the source fence and signal the target to continue. Check HTTP readiness and persist ownership before allowing traffic. Release the source and staging files after activation.

The controller runs as a CLI with no listening port. Data streams over SSH. Only one transaction may run at a time. A controller journal and worker reservations survive interruption. Both peers must be reachable for recovery of a move.

## First deployment

Read the [operator guide](docs/operations.md) for NixOS setup, traffic handoff, backups, recovery and limits. [Run the two-host lab](tests/live/README.md) to qualify a pair with HAProxy, an open-file workload and SQLite. See [live test results](docs/validation.md) for client timings and failure cases.

After installation, run these commands as root on the controller. The first `bootstrap` creates a **new** service and a blank private ext4 image. Existing Docker volumes and containers require a separate, application-specific import.

```sh
c4-migrate validate
c4-migrate bootstrap demo a
c4-migrate health demo
c4-migrate check demo b
c4-migrate move demo b
c4-migrate status
```

A successful `check` verifies admission prerequisites. Each move also checks live convergence. Follow JSON progress on stderr and read the final JSON on stdout. For example, `c4-migrate status | jq '.last | {rounds, durationMs, bytes}'` shows why the last move switched or stopped.

## Performance options

The NixOS module defaults to full volume scans and ordinary restore. Two opt-in options reduce time on the stopped path.

- `volumeTracking = "verify"` compares Linux dm-era change tracking with full scans. After validation, `"era"` transfers and verifies only dirty 64 KiB blocks following the verified baseline.
- `lazyRestore = true` uses a pinned CRIU patch and a local page handler. The target already has every page. It can resume before populating its entire address space.

For a single-process container, the separate controller option `migration.stageStopped` asks CRIU to leave the restored process stopped. This provides an inspection point between restoration and execution. The controller continues immediately after verifying both sides. The [two-host witness](tests/live/README.md#observe-the-stopped-receiver) holds the process longer for observation.

On the tested 16 GiB pair, 24 alternating moves with stopped restore completed 38,816 requests with no errors. The largest completion gap was 887 ms. A separate series reached 1,284 ms request latency during pre-copy. See the [workload limits and comparison](docs/validation.md#comparison-and-limits) before choosing budgets.

The [pair example](examples/pair.nix) accepts these lab settings after qualification.

```nix
lazyRestore = true;
volumeTracking = "era";
stagingMiB = 4608;
migration = {
  stageStopped = true;
  targetDeltaMs = 35;
  maxPauseMs = 1000;
  overheadMs = 700;
};
```

See [implementation and timing](docs/design.md) for compatibility requirements, why the patch exists and what the time estimates cover. Application readiness and the ingress integration determine the actual client interruption. There is no general downtime guarantee, automatic failover or migration of established backend connections. The HAProxy implementation is test-only. No NetBird changes are required in this repository.

## Build and test

The CLI needs Go 1.25 or newer and has no third-party Go dependencies. The lab and verification tests use Python 3.11 or newer. The runtime supports x86-64 Linux. Use the pinned flake on a Linux builder.

```sh
make check build
nix flake check --no-update-lock-file
nix build --no-update-lock-file
```
