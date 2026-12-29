# cMotion

Move a running Docker service or a managed Compose project between compatible NixOS hosts. Inspired by [vMotion](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/vmotion.md), cMotion copies memory and disk changes while the application serves requests. A single controller coordinates CRIU, Docker, ext4 and the traffic handoff when the predicted interruption fits the configured budget.

The command is `cmotion`. Upgrading from C4-Migrate? The [upgrade notes](docs/operations.md#upgrading-from-c4-migrate) cover the command aliases, NixOS options and existing workload state.

**Scope** — planned maintenance of managed, single-writer services on trusted machines. The project is a release candidate for controlled pilots. Qualify the exact service, storage, host pair and ingress before scheduling a production move. Docker classifies [checkpoint and restore as experimental](https://docs.docker.com/reference/cli/docker/checkpoint/).

The default [cutover policy](docs/design.md#convergence) prefers **500 ms** of total interruption and admits estimates up to **999 ms**. Measure the hold through activation and check the largest client gap and slowest request independently. A stalled or overloaded source can keep serving while the move is declined.

## Build

The CLI needs Go 1.25 or newer and uses the standard library. Live migration requires compatible x86-64 Linux hosts. [`main.go`](main.go) starts the controller or worker in [`internal/migration/`](internal/migration/).

```sh
make check build
./bin/cmotion --help
```

`make check` runs static checks. The [test suite, benchmarks and NixOS flake](https://github.com/Blueteam-au/cMotion-testing) live in `cMotion-testing`. With both repositories side by side, run the suite against your current cMotion changes from this directory.

```sh
make -C ../cMotion-testing check CMOTION_SRC="$PWD"
```

## How it works

1. Verify the owner, both workers, pinned images, kernel, CPU, runtime, memory and disk space. Prepare a fresh network namespace, stopped receiver and private volume.
2. Copy a baseline while the service runs. Repeat CRIU pre-dumps and disk deltas. Measure the combined transfer time and estimate the whole pause after each round. Cancel before holding requests if convergence stalls, time runs out or there is insufficient room for a final checkpoint.
3. Ask the ingress hook to hold requests and drain existing backend work. Check the remaining pause budget. Take the final checkpoint, confirm exit, unmount the source volume, transfer and verify the remaining changes.
4. Restore on the target. Optionally verify the restored process is stopped, recheck the source fence and signal the target to continue. Check HTTP readiness and persist ownership before allowing traffic. Release the source and staging files after activation.

The controller runs as a CLI with no listening port. Data streams over SSH. Only one transaction may run at a time. A controller journal and worker reservations survive interruption. Both peers must be reachable for recovery of a move. An optional [recovery guard](docs/operations.md#controller-recovery-guard) on the controller can reconcile an interrupted live move when the CLI exits.

## First deployment

Read the [operator guide](docs/operations.md) for prerequisites, traffic handoff, backups and recovery. The [NixOS installation guide](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/nixos.md) covers packaging and host setup. Qualify each pair using the [two-host procedure](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/README.md).

After installation, run these commands as root on the controller. The first `bootstrap` creates a **new** service and a blank private ext4 image. Existing Docker volumes and containers require a separate, application-specific import.

```sh
cmotion validate
cmotion bootstrap demo a
cmotion health demo
cmotion check demo b
cmotion move demo b
cmotion status
```

A successful `check` verifies admission prerequisites. Each move also checks live convergence. Follow JSON progress on stderr and read the final JSON on stdout. Use `cmotion status | jq '.last | {phase, policy, rounds, finalForecast, downtime, durationMs, bytes}'` to see why the last move switched or stopped.

## Compose projects

See the [Compose guide](docs/compose.md) and [example](examples/compose.yaml) for supported declarations. Render the project once on a trusted workstation. Put the resulting mapping in `workloads` on both hosts, enable `migration.stageStopped` and provision one NixOS `composeSlots` entry per service.

```sh
make build
./bin/cmotion compose examples/compose.yaml > workloads.json
```

Use `cmotion bootstrap catalog a` for the first deployment and `cmotion move catalog b` to move the entire group. cMotion supports a single ingress, private service discovery, dedicated Docker named volumes and host bind mounts. Every member must be ready before activation. Existing standalone Compose deployments need a separate import.

## Performance and limits

Upgrade both hosts together to worker protocol 4 between transactions. See [migration tuning](docs/operations.md#migration-tuning) and [implementation and timing](docs/design.md) for forecasts, disk verification, staging and optional optimizations. The controller checks readiness and holds ingress during cutover. It cannot guarantee a maximum client gap or migrate established backend connections.

The [two-host qualification](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/subsecond-validation.md) measured 60 successful moves under one second and five refusals before the hold. In a separate [Sydney to Frankfurt experiment](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/freeze-validation.md), all eight moves that overlapped the filesystem freeze with the final checkpoint and delayed source exit stayed below one second. Both forced WAN rollbacks exceeded that target. The delayed-exit patch is for lab use only.

## Licence

Copyright 2026 Blueteam.au. cMotion is licensed under the [Apache License, Version 2.0](LICENSE) (`Apache-2.0`). See [NOTICE](NOTICE) for attribution.
