# C4-Migrate

Move a running Docker service or a managed Compose project between compatible NixOS hosts. A single controller coordinates CRIU, Docker, ext4 and an external traffic handoff. Memory and disk changes move together until the predicted interruption fits the configured budget.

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

## Compose projects

See the [Compose guide](docs/compose.md) and [example](examples/compose.yaml) for supported declarations. Render the project once on a trusted workstation. Put the resulting mapping in `workloads` on both hosts, enable `migration.stageStopped` and provision one NixOS `composeSlots` entry per service.

```sh
./c4-migrate compose examples/compose.yaml > workloads.json
```

Use `c4-migrate bootstrap catalog a` for the first deployment and `c4-migrate move catalog b` to move the entire group. C4 supports a single ingress, private service discovery, dedicated Docker named volumes and host bind mounts. Every member must be ready before activation. Existing standalone Compose deployments need a separate import. See the [multi-service qualification](docs/compose-validation.md) for client timings, data checks and recovery tests.

Five optimized migrations of a five-service project with **64 GiB of application RAM and 80 GiB of files** had maximum gaps of **1.55–1.95 seconds** between successful client writes. The test used three named volumes and two bind mounts. All 17,213 writes were acknowledged. These are measurements from a same-zone pair with local paging and disk change tracking enabled.

A separate [higher write rate test](docs/compose-validation.md#staging-limits-under-frequent-writes) used 66 GiB of RAM and 5 GiB of initial file data. Client gaps were 1.50–1.82 seconds with ordinary pages. A [lab experiment preparing transparent huge pages](docs/compose-validation.md#transparent-huge-pages) achieved 1.023 and 0.972 seconds. Both prepared moves kept disk readback enabled.

## Performance options

See the [local performance measurements](docs/performance.md) for benchmark commands, workloads and the limits of the results.

The NixOS module defaults to full volume scans and ordinary restore. Two opt-in options reduce time on the stopped path.

- `volumeTracking = "verify"` compares Linux dm-era change tracking with full scans. After validation, `"era"` transfers and verifies only dirty 64 KiB blocks following the verified baseline.
- `lazyRestore = true` uses a pinned CRIU patch and a local page handler. The target already has every page. It can resume before populating its entire address space.

The controller defaults to `migration.diskVerification = "readback"`. To omit the second local disk read for a particular move, use `c4-migrate --disk-verification stream move catalog b`. The receiver always verifies stream checksums and the complete block manifest. Review the [storage trade-off](docs/compose.md#disk-verification) before opting out.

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
