# Attached disk validation on two Linux guests

The 31 December 2026 UTC tests moved a Kubernetes StatefulSet with one writable claim between two K3s workers and back. Kubelet created a new Pod sandbox. The original Pod UID, address and attachment were replaced. The data stayed on the same private ext4 device, which the provider physically removed from one guest before exposing it to the other. The process, file and writer evidence had to match before the destination could serve.

Both guests ran on one ARM64 host under QEMU. Each booted its own Linux 6.12 kernel and had 1,536 MiB of RAM. The tests used K3s v1.34.1, containerd, runc, CRIU, one 128 MiB virtual disk and Kubernetes CSI sidecars. The controller and node services for this disk are test fixtures. The results do not qualify a production CSI driver, a shared cloud disk, a network partition or worker loss.

## What was tested

* The first trial used direct publication. Later trials used global staging and one Pod bind mount, a verified interval with no publication on either worker and a new VolumeAttachment. Both ReadWriteOnce and ReadWriteOncePod ran with a single writer.
* [API requests](requests.md) and [node evacuation](node-runtime.md) added an immutable member list, a disruption-budget check, UID-guarded replacement, incident recovery and an inventory of lingering CRI sandboxes. A negative control left a VolumeAttachment after clearing the application inventory. The node could not pass.
* The [imported controllers](controller-import.md) started as ordinary Redis workloads before the migration RuntimeClass was installed. The Deployment and StatefulSet revisions, immutable configuration and process layouts were checked across the move. The StatefulSet kept the original PV and claim. Independent evidence included the Redis run ID, in-memory catalog, acknowledged write chain and append-only file.
* The [database trial](architecture.md#postgresql-session-on-a-statefulset) used a separate seven-process PostgreSQL 17 fixture. It checks the same live database session, start instant, backend process, in-memory identifier, descriptor position, write chain and file hashes. A file mismatch blocks restore. A clean shutdown and offline page checks complete the trial.
* The last profiles added [selected controller observations](csi.md#verify-a-selected-disk-through-controllergetvolume), [interrupted grant recovery](csi.md#recover-a-lost-grant-acknowledgement) and [Pod-specific mounts](csi.md#bind-a-mount-to-one-pod-uid). Each addition requires its own evidence. An earlier trial without a field does not count toward that claim.

## Measurements

Twelve completed trials covered 120 committed moves, 36 deliberate rollbacks, 15 return evacuations and 432,145 verified application writes. Each trial included one budget refusal, a controller failure leading to rollback, a failed transfer, a rejected cold start and an evacuation refusal. The coordinator was killed 96 times and a staging receiver 12 times. There were 95 NativeMigration requests across ten trials. None of these completed trials detected an integrity failure. Two incomplete attempts, one involving a database file mismatch, are described below.

| Committed moves | Count | Median duration (ms) | Median application hold (ms) | Maximum reply gap (ms) | Worst request (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| All | 120 | 8,632.45 | 4,341.90 | 28,634.580 | 28,614.144 |
| Memory only | 90 | 8,338.90 | 3,542.55 | 6,975.185 | 6,954.237 |
| Attached disk | 30 | 28,880.65 | 23,848.05 | 28,634.580 | 28,614.144 |
| Staged disk | 28 | 29,097.15 | 24,063.10 | 28,634.580 | 28,614.144 |
| Imported StatefulSet disk | 14 | 29,594.55 | 24,524.60 | 28,634.580 | 28,614.144 |
| PostgreSQL disk | 10 | 29,446.60 | 24,419.95 | 27,193.958 | 27,173.646 |
| Pod-specific publication | 8 | 29,097.15 | 23,983.70 | 26,963.978 | 26,943.834 |

Only the first two subgroups partition the total. The later rows overlap. The shortest application hold was 1,706.7 ms and the longest was 28,629.4 ms. No hold or client gap met one second or 500 ms. The relay kept a persistent client with a short-lived Service connection per write. This does not demonstrate transfer of an arbitrary existing TCP connection.

Of 30 disk moves, median release took 9,137.9 ms from accepted eviction to confirmed vacancy. Median attachment took 9,336.05 ms from permission through scheduling, publication, mounting, sandbox preparation and verification. These are separate medians. The 140 selected controller observations include a fresh vacancy check for each of the 12 conditional grants. Three first grants were interrupted before creation and two lost a durable reply. All five reconciled the authorized claimant and generation. Eight moves also verified the UID at publication.

The imported controllers contributed 48,770 StatefulSet writes and 60,926 Deployment writes. PostgreSQL contributed 18,754 SQL writes. Each of ten database moves compared 985 files before restore. The trial kept 20 file manifests in private storage. No database payloads or path inventories are in the exported CSVs.

| Resource or recovery measurement | Result |
| --- | --- |
| Logical initial, delta and final checkpoint bytes | 554,807,798 / 95,056,503 / 153,651,667 |
| Encoded initial, delta and final frame bytes | 112,431,967 / 12,867,346 / 22,657,418 |
| Median ratio of final to initial logical bytes | 0.2491 |
| Replicated disk bytes | 0, the same device was reattached |
| Median combined worker CPU, baseline and during moves | 0.177 and 0.52985 cores |
| Median signed worker memory change | +62,386,176 bytes |
| Median recovery on 72 interrupted commits | 1,927.0 ms |
| Median recovery on 36 rollbacks | 423.2 ms |
| Median evacuation duration and recovery | 79,276.6 ms across 15 evacuations and 1,489.25 ms across 12 interrupted evacuations |
| Median wait for source runtime cleanup | 14,807.1 ms across 13 checks, maximum 51,086.3 ms |

Worker measures include the control plane and other activity. Frames exclude transport and provider I/O. The checkpoint ratio reflects repeated verified checkpoint transfers on this kernel. It does not certify dirty page tracking. Runtime cleanup happened after publication and counts toward node clearance. Do not compare these timings directly with a Docker migration or a different kernel.

## Unfinished attempts and limitations

Two additional attempts are excluded from the timing series.

* An early evacuation finished eight moves but failed the stale-sandbox control. The final disk move took 30,324.6 ms, long enough to expire a 30-second CRI sample. Now a staged evacuation moves the StatefulSet before the memory-only Deployment. The queue must show the disk fully clear while that Deployment is pending, then reject the previous active sandbox against an empty API view. The freshness threshold is unchanged. The first successful run in this order needed an offline verifier correction to recognize the new sequence. Its original, unedited journals are counted once.
* A PostgreSQL ReadWriteOncePod attempt stopped before the first database restore. The frozen file inventory digest differed from the newly mounted data after three earlier memory-only moves. Treat this as an unresolved integrity refusal. The old trial retained only the aggregate hashes, so the changed file and cause are unknown. The driver now saves a private canonical per-file manifest on each side, compares them and verifies their digests on replay. Subsequent matching handoffs do not resolve the earlier discrepancy.

The control plane, trusted provider, external client and local authority survived the injected process deaths. No automatic retry is allowed after ambiguous hotplug, extra mounts, changed files or lost provider state. Data integrity takes priority over recovery time. A read of a Kubernetes VolumeAttachment or a CSI capacity report alone cannot prove exclusive backend ownership.

## Reproduce

Use matching branch checkouts and the companion repository's `tests/runtime/README.md` sections on independent Linux workers, staged imports and interrupting an attachment grant. In the companion checkout, use a private work directory, pinned guest inputs and an empty result directory per invocation. These commands require local virtualization and provision no paid infrastructure.

```sh
export CMOTION_SRC="$(cd ../C4-Migrate && pwd)"
work="$(mktemp -d)"
ATTACH=1 POSTGRES=1 tests/runtime/vm.sh --prepare "$work/base"
ATTACH=1 POSTGRES=1 VM_INPUTS="$work/base" tests/runtime/vm.sh --compact "$work/guests"

export VM_INPUTS="$work/guests" GUEST_MEMORY_MIB=1536 ATTACH=1 CSI_STAGE=1
export AUDIT_MOUNTS=1 AUDIT_CSI=1 AUDIT_PUBLICATION=1 PIN_GRANT=1
export LOCAL_API=1 DIRECT_CRI=1 AUDIT_OCI=1 AUDIT_ROUTES=1 RESTORE_CRASH=1
export NODE_RUNTIME=1 NATIVE_REQUESTS=1
ACCESS_MODE=ReadWriteOncePod GRANT_CRASH=after IMPORT_CONTROLLERS=1 CLAIM_IMPORT=1 \
  EXEC_LAYOUT=1 MOUNT_CONFIG=1 tests/runtime/vm.sh "$work/redis"
ACCESS_MODE=ReadWriteOnce GRANT_CRASH=before POSTGRES=1 ROUNDS=2 \
  tests/runtime/vm.sh "$work/postgres"
python3 -B tests/runtime/report.py "$work/redis"
python3 -B tests/runtime/report.py "$work/postgres"
python3 -B tests/runtime/aggregate.py --series runtime
```

For a Redis failure before grant creation use the Redis command with `ACCESS_MODE=ReadWriteOnce GRANT_CRASH=before` and another result directory. The raw reports and checkpoint frames can contain private data. The published series contains only measurements and counts. On an incomplete move compare the last journal phase, the attachment IDs, device generation, both kernel mount views and the status of the replacement Pod. Keep the worker fenced. Do not remove attachment objects or manually authorize a restore.
