# Moving a Compose project

cMotion manages one generation of a complete [Compose project](https://docs.docker.com/compose/). A single command migrates all its services, including their RAM, open files and managed data. One durable owner controls the project, and one ingress hook controls its published port. Clients need an independent traffic endpoint that can hold requests and drain the old backend. The repository includes HAProxy only in the test lab.

## Check the fit first

Use this path for a new managed deployment on compatible, trusted NixOS hosts. cMotion creates Docker resources from the rendered model and owns start, stop, recovery and migration. An existing `docker compose up` deployment, a populated Docker volume or a directory containing user files needs an application-specific offline import. Never point the migrator at existing live writers. Keep independent backups.

- Use one to eight services. Give each one a digest-pinned image, an explicit `mem_limit` in whole MiB, `read_only: true` and one process. Threads in that process are allowed. Use an image entrypoint, an optional command and explicit environment values. Keep secrets out of Compose models, command arguments and the Nix store.
- Use the default project bridge. Publish one fixed ingress TCP port on one service. On each other service expose one private TCP port. The private port can be the same across services. cMotion binds the published port to the host's configured private address. Protect it so all client traffic uses the handoff endpoint.
- Use short `depends_on` for startup ordering. Dependencies start first and pass their HTTP probes before the next group starts. Maintenance shutdown reverses that order. Service names resolve through [Docker's embedded DNS](https://docs.docker.com/compose/how-tos/networking/). IPs may change. Re-resolve names and drain connections before the checkpoint.
- Add one `x-cmotion` entry per service. Set `healthPath` to a side-effect-free HTTP GET that returns 200 within 800 ms with at most 16 KiB of response. Set `matchBody: true` to compare its exact response before and after restore. Use stable process and data identifiers. Have the API's readiness endpoint exercise dependencies. Keep health responses independent of timestamps, hostnames and backend IPs.
- Give every mount its capacity in `sizeMiB` keyed by the *container target*. Each capacity is 64 to 65,536 MiB. A service may have zero to eight mounts. Each target must be disjoint. Each volume or bind source has one writer in one service.
- Close in-flight work and quiesce all autonomous writers at the hold hook. The project barrier gates ingress and host ownership. Database transactions spanning services still need an application consistency protocol. A timeout halfway through a fan-out write can leave an unacknowledged partial operation. Use transaction IDs, idempotency and application-level recovery.

The importer rejects unsupported resolved fields. Restrictions include replicas, external networks and volumes, shared disks, devices, privileged containers, file mounts, writable container layers, custom entrypoints, health-check commands and automatic restart policies. Project and service names are lowercase letters, digits or hyphens, must start with a letter and have at most 40 characters. The root filesystem is recreated from the original image. Use managed mounts for all persistent writes.

## Render once

Use `x-cmotion` in new projects. Existing `x-c4-migrate` definitions are supported. Use one key per project. Switching between the two spellings preserves the workload fingerprint.

The [example Compose file](../examples/compose.yaml) has two services, a named volume and a host bind mount. Run the following on a trusted workstation with the Docker Compose plugin. Use the same rendered file on both hosts.

```sh
make build
./bin/cmotion compose examples/compose.yaml > workloads.json
```

The command runs [`docker compose config --format json`](https://docs.docker.com/reference/cli/docker/compose/config/), validates the resolved project and prints a `workloads` mapping. Only use trusted inputs. Compose resolves paths, variables and includes on the rendering machine. For several files, render their combined model first and pass the resulting Compose JSON to `cmotion compose`. Changing the project definition changes its fingerprint.

With the [pair module](../examples/pair.nix), add these arguments on both hosts. Choose timings from your own measured load. Provision at least one restore slot per service in the largest project. The controller serializes different projects.

```nix
workloads = builtins.fromJSON (builtins.readFile ./workloads.json);
composeSlots = 2;
lazyRestore = true;
volumeTracking = "era";
stagingMiB = 4608;
migration = {
  stageStopped = true;
  profile = "availability";
  preferredPauseMs = 500;
  maxPauseMs = 999;
  drainMs = 50;
  overheadMs = 500;
  maxSeconds = 1200;
  diskVerification = "readback";
};
```

Follow the [operator guide](operations.md) to configure the worker key, host trust, ingress contract, images, backups and operating limits. Install the same cMotion build and runtime settings on both peers before bootstrap. Size staging for all pre-copies, plus one more full memory pass with 128 MiB per-service margin. Also budget physical RAM on the receiver for the processes themselves, disk indexes, file cache, Docker and other applications. Check free disk space for the sum of all capacities and a retained prior generation. cMotion checks aggregate capacity at preflight and before holding traffic.

Run on the controller after installing the traffic hook and pre-pulling the pinned images on both machines.

```sh
cmotion validate
cmotion bootstrap catalog a
cmotion health catalog
cmotion check catalog b
cmotion move catalog b
cmotion status | jq '.last | {policy, rounds, durationMs, bytes, members}'
```

Use `docker compose -f examples/compose.yaml ps` on the owner for observation. Never run Compose lifecycle commands, manually restart a member, prune volumes, or edit cMotion's backing files. Use `cmotion stop catalog SIGINT` and `cmotion cold-start catalog` for planned maintenance if the application handles SIGINT. A cold start loses RAM. Project updates require a planned redeployment. The single-workload `update` and `cancel-start` commands do not support projects.

## Storage identity

Each mount has its own generation-specific private ext4 disk. cMotion formats only a new private image. Empty mounts start blank, without image contents copied into them. Each disk is independently synchronized, unmounted on the source and mounted on the receiver before restore.

| Compose source | Docker inspection on the owner | Ownership and backing |
| --- | --- | --- |
| `content:/data` | `Type=volume`, `Name=catalog_content` | Project-scoped [named volume](https://docs.docker.com/engine/storage/volumes/) using the local driver's bind option to the managed ext4 mount. cMotion checks the driver, source directory, project, service and generation. |
| `/srv/c4-migrate/catalog/archive:/archive` | `Type=bind` with the exact host source | A dedicated [bind mount](https://docs.docker.com/engine/storage/bind-mounts/) under `/srv/c4-migrate/<project>/<name>`. The directory must be empty or absent. Symlinks and occupied locations are rejected. Keep the parent root-owned and inaccessible to other writers. |

The inactive host can retain an empty labelled network, empty bind directories and a `previous.raw` per disk for offline recovery. A named volume on the former owner is removed after retirement. A stale or foreign Docker volume with the requested name blocks preparation.

For an offline backup, stop the **whole** project through cMotion and verify the maintenance receipt. Under `/var/lib/c4-migrate/worker/volumes/`, the first mount of each service uses `<project>.<service>/<generation>.raw`. Further mounts use `<project>.<service>.1/<generation>.raw`, `.2` and so on in resolved mount order. Save every current-generation disk, the rendered mapping and the controller state together. Confirm every disk is unmounted before copying it. Retired images can lack acknowledged writes.

## Consistency and recovery

1. Reserve the workers for the whole project. Each service has its own SSH stream, CRIU image chain, Docker network holder, restore runtime and optional local page handler. The holders provide service aliases while keeping the application network namespaces replaceable.
2. Transfer memory and disk changes in parallel across services. A service transfers its multiple disks in order. Measure the wall time of the parallel group, include the slowest disk payload, and repeat until the configured budgets admit the cutover. If the group fails admission, leave ingress on the source.
3. Drain once. Checkpoint all workers, fence every old process and unmount every source disk. Each worker sends its disks and then its memory without waiting for slower members. Join and verify all final transfers before restore. CRIU saves connection-tracking records even for an external network namespace. cMotion keeps the old namespace's NAT records out of both restore trees so Docker's new resolver port is used.
4. Restore all candidates stopped. Verify every task's stopped state, recheck the source fence, and resume the group. Probe all services before durably committing the owner and asking the hook to activate it. One failed restore or probe blocks the entire switch.
5. If interrupted, use `cmotion status` and `cmotion recover`. Before commit, fence and discard all candidates before resuming any source. After commit, recovery drives activation and cleanup forward. If a peer is unreachable, keep ingress held until ownership is confirmed. The [recovery guide](operations.md) describes the explicit RAM-loss path.

## Disk verification

`migration.diskVerification` defaults to `readback`. Both modes verify each received block against the transmitted SHA-256 digest, compare the complete block manifest and fsync the staged disk. Neither changes memory checksums, SSH, identity checks, fencing, filesystem ownership, readiness or the stopped barrier.

- `readback` also reads back the staged content after synchronization. With era tracking the first pass checks the baseline and subsequent passes re-read changed blocks. In full-scan and tracker-audit modes the receiver scans the other blocks in parallel. A read can hit the page cache. Use storage-level integrity and backups too.
- `stream` omits the independent destination reread. It checks the file identity and modification time between passes and trusts successfully synchronized writes. It can miss a bad local write that leaves the expected metadata in place.

Override the configured mode for one move with `cmotion --disk-verification stream move catalog a`. The job records the resolved policy. Inspect `.last.bytes["readback-disk-0"]` and `.last.durationMs["readback-disk-0"]` for baseline work. The project time is the maximum per-service total, including serial mounts. Some work overlaps. Use client measurements to assess downtime.
