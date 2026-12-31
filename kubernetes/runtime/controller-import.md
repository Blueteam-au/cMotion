# Import a running StatefulSet with an existing claim

This experiment combines [pre-existing processes](architecture.md#importing-a-process-that-predates-the-runtimeclass) and the [NFS release protocol](architecture.md#non-attaching-csi-exports). It uses an ordinary one-replica Deployment and a one-ordinal StatefulSet in a private local K3s cluster. Both start under the default runc handler, with their own dedicated ClusterIP, disruption budget and immutable ConfigMap. The StatefulSet has a headless Service and a mounted NFS CSI volume. The additional runtime binary is installed on the hosts. The cMotion RuntimeClass and admission webhook do not yet exist.

## Claims the evidence can support

1. Capture the actual original Pod and process. Record its immediate and top-level owners, revision, Pod spec fingerprint, budget identity, Service and mounted configuration. Require two independent Redis run IDs, different execution layouts and different catalog digests. Read the grant and backend, claim and PV identity, driver identity, publication and [node statistics](csi.md#optional-statistics-for-a-mounted-filesystem) for the StatefulSet.
2. Create the RuntimeClass and repeat the original task and data checks. A different Pod, fresh runtime or changed export ends the trial. The test does not convert the running Pod in place.
3. On each transaction, check the Deployment's exact ReplicaSet or the StatefulSet's original ordinal. Use the existing admission, disruption budget and placement checks. After frozen checkpoint and successful eviction, require the real controller to create a gated replacement. The [ledger](../cmd/cmotion-decision/import_controller.go) requires the original controller, budget and mounted configuration.
4. The StatefulSet must release the old publication, revoke access and grant only the new worker access to the same backend. Check the backend serving instance separately from the PV UID. The original instance must match the original Pod. Every new grant must differ from the previous instance. A lost acknowledgement does not establish a release.
5. Start the restored process through the normal destination shim. Compare the [execution layout](execution.md) while stopped and again through CRI. Require the original run ID, catalog, configuration and write chain, and the same AOF file descriptor, offset and digest on the StatefulSet. Verify the new UID, routing and the first acknowledged write. Recheck the owner after the return evacuation.

The Redis catalog on the StatefulSet can also be recovered from its AOF. A matching catalog alone cannot establish execution continuity. Redis generates its run ID in memory. A cold restart would change that ID and must fail the verification. The original Pod UID, IP, shim and host PID are expected to change on successful moves.

## Run the experiment

Use the matching `feat/native-workload-migration` checkouts. In `cMotion-testing` follow the prerequisites in `tests/runtime/README.md` for the disposable Docker Desktop lab. The following example assumes a sibling application checkout named `C4-Migrate`.

```sh
export CMOTION_SRC="$(cd ../C4-Migrate && pwd)"
out="$(mktemp -d)/trial"
CLAIM_IMPORT=1 IMPORT_CONTROLLERS=1 EXEC_LAYOUT=1 MOUNT_CONFIG=1 \
  CSI=1 DYNAMIC=0 ACCESS_MODE=ReadWriteOnce NODE_STATS=1 AUDIT_CSI=1 AUDIT_MOUNTS=1 \
  AUDIT_ROUTES=1 DIRECT_CRI=1 AUDIT_OCI=1 LOCAL_API=1 RESTORE_CRASH=1 \
  tests/runtime/local.sh "$out"
python3 -B tests/runtime/report.py "$out"
```

On failure compare `controller-originals.json` with each transaction's `origin.single`, `sourceRoutes`, `mountScope`, `shareSource` and `nodeStats` as applicable. The current decision and ownership records are authoritative. Logs or workload readiness cannot replace a missing acknowledgement. Keep the private evidence off public channels.

The two lab workers share a kernel. This profile does not cover a controller rollout, other ordinals writing the claim, driver failover, forced detachment, an independently administered export, general controller templates or arbitrary clients. The installed operator and read-only workload previews retain their previous behavior.

The [supervised first-write profile](publication.md#recovering-a-queued-write-on-an-imported-statefulset) tests two additional failure points with the same original storage and process checks. It verifies the first new transaction in the AOF before allowing the writer to continue.

## Import a staged disk on independent workers

The ARM64 [VM lab](csi.md#staging-and-release-in-the-vm-lab) uses different Linux kernels. The same two controllers and their Redis tasks run before the cMotion RuntimeClass and admission webhook exist. Here the StatefulSet already owns a static 128 MiB ext4 claim. It has a kubelet staging mount, a Pod bind mount and exactly one provider attachment. Both workers already have the additional runtime handler installed. This does not demonstrate adoption on an unmodified cluster.

From the application checkout, use matching revisions of both repositories and the VM prerequisites in `tests/runtime/README.md` in the testing checkout.

```sh
out="$(mktemp -d)/trial"
CMOTION_SRC="$PWD" GUEST_MEMORY_MIB=1536 ATTACH=1 CSI_STAGE=1 \
  ACCESS_MODE=ReadWriteOncePod AUDIT_CSI=1 AUDIT_MOUNTS=1 LOCAL_API=1 \
  DIRECT_CRI=1 AUDIT_OCI=1 AUDIT_ROUTES=1 RESTORE_CRASH=1 NODE_RUNTIME=1 \
  NATIVE_REQUESTS=1 IMPORT_CONTROLLERS=1 CLAIM_IMPORT=1 EXEC_LAYOUT=1 MOUNT_CONFIG=1 \
  ../cMotion-testing/tests/runtime/vm.sh "$out"
python3 -B ../cMotion-testing/tests/runtime/report.py "$out"
```

* The [request](requests.md#move-an-attached-statefulset-disk) pins the current writer. Independently, the import record retains the first attachment UID, initial provider generation, original claim and volume binding, stage key, driver version digest and both registrations across the entire history. A later transaction cannot reuse the initial attachment.
* The source must be retired, unpublished, unstaged and detached. Check both workers again after the deliberate coordinator interruption. Only then allow the other guest to attach the same medium. Each fresh publication requires a new attachment UID and a single verified stage and bind on the new worker. No PVC payload travels in checkpoint frames.
* On return, verify that the Deployment and StatefulSet retain their controller identities and original configuration. Before declaring the cordoned worker clear, reject the conflicting CRI sample, check for abandoned mounts and routes, and wait for kubelet cleanup. The only retained workload is the same CSI registrar DaemonSet Pod.
* For a repeated round trip set `ROUNDS=2 ACCESS_MODE=ReadWriteOnce` in the command. This experiment excludes PostgreSQL, reused or arbitrary CSI drivers, rollout changes, multiple owners and independent writers. It uses a controlled writer relay. Client connections directly to the old Pod are outside this profile.

For troubleshooting compare the import's `single.disk` record with the first `csiSource`, then compare each `csiTarget` with the following `csiSource`. Inspect `mountScope`, the provider generation, `runtime-*.json` and the evacuation ledger before attempting recovery. Never reconstruct a missing permission from a healthy Pod, a bound claim or a VM power state.

The [independent guest disk series](disk-stage.md) includes fourteen moves of an existing StatefulSet claim and fourteen of its companion Deployment. The attached claim took a median 24,524.60 ms under hold. The other experiments below used different storage.

## Observed round trips

On 30 December 2026 UTC the above profile and a second run with `ACCESS_MODE=ReadWriteOncePod STATS_ROLLBACK=1` completed two round trips each for the imported Deployment and StatefulSet. The other two workloads in each run were storage-free standalone Pods. Across all four workloads the two runs committed 16 moves, rolled back seven deliberate faults, verified 49,987 writes and detected no integrity failure. They included 17 controller deaths, two interrupted receivers and one dial retry before any bytes were sent.

| Imported workload | Moves | Verified writes | Median total (ms) | Median hold (ms) | Worst client gap (ms) | Worst latency (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Deployment | 4 | 12,025 | 12,395.6 | 8,200.45 | 8,249.143 | 8,228.846 |
| StatefulSet with PVC | 4 | 10,914 | 19,864.5 | 12,783.0 | 13,855.007 | 13,834.798 |

Every outward StatefulSet move recovered after losing the controller with the export stopped. Each return recovered following a restore. The ReadWriteOncePod run also lost the controller before eviction and verified the original publication and process during rollback. Recovery took 1,884.5 ms within a 3,818.2 ms hold. No move reached a one-second hold.

For the four StatefulSet commits the checkpoint frames totalled 7,821,933 initial bytes, 1,125,183 delta bytes and 1,500,116 final bytes. The median ratio of final to initial uncompressed checkpoint bytes was 0.3588. Shared-volume reuse copied no PVC payload between workers. The median combined worker sample was 0.406 cores and the median change in worker memory was 82,556,928 bytes. These include cluster activity and are not isolated migration overhead.

The first report rejected the NFS history because the layout verifier still required storage-free imports. The corrected verifier admits only the imported StatefulSet with the pinned binding. The original history passed replay without a new migration. The matching `cMotion-testing/docs/results/2026-12-30-local-native-import-volume-{trials,moves}.csv` files contain the sanitized measurements.
