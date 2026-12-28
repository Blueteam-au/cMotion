# C4-Migrate

Plan and execute a live handoff of a managed Docker service between two NixOS hosts. C4-Migrate copies memory with CRIU and moves an optional persistent ext4 volume incrementally. A single controller drives the move over SSH. A local handoff executable owns ingress coordination. HAProxy is confined to the development tests.

**Status — pilot.** Use isolated hosts, backups and a maintenance window. This project targets planned moves, with a healthy controller and trusted hosts. The two endpoints must be compatible, the workload must be managed from creation, and ingress must support holding and draining requests. There is no automatic failover during partitions.

## Sequence

1. Verify host and runtime compatibility, image identity, workload configuration, readiness and staging capacity. Create a stopped receiver and a fresh network namespace.
2. Copy a live block baseline and run two incremental memory passes. Transfer directly between the workers through the controller over SSH. No object store or exposed worker port is required.
3. Hold new requests and drain backend connections. Record the source health fingerprint. Checkpoint the process, confirm exit, unmount the volume, send changed blocks and verify the staged disk.
4. Send the final memory delta. Restore through Docker using the local containerd CRIU path. Check readiness against the new instance.
5. Persist the ownership decision **before** asking ingress to activate the receiver. Retire the old instance only after acknowledgement.

Failures before the decision trigger rollback after fencing the receiver. An uncertain activation stays committed to the destination. Inspect `c4-migrate status` and run `c4-migrate recover` to reconcile an interrupted job. Never start either container manually while a job is unresolved.

## Build

Use Go 1.25 or newer. The Go module has no third-party dependencies.

```sh
make check build
nix build
```

The NixOS module is exported as `nixosModules.default`. It configures the Docker runtime, a private RAM staging area and an optional restricted SSH key. The runtime supports one transaction per node. It requires root privileges, pinned images and the same release on both ends.

```sh
c4-migrate validate
c4-migrate bootstrap demo a
c4-migrate check demo b
c4-migrate move demo b
c4-migrate status
```

Use the demo commands only with the test definition. The helper creates a new service and formats a new, private image for its volume. Existing Docker containers and arbitrary paths are never imported implicitly. Plan for the full scan time of the persistent disk at cutover. Keep application data on the configured mount and use a readiness endpoint safe to call repeatedly.

The controller has no reverse proxy or NetBird dependency. The development driver lives under `tests/live`. Production traffic integration, node recovery and operational bounds must be validated in each intended deployment.
