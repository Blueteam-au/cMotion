# Verify that a bound volume has finished changing

A bound claim can still be expanding. The [Kubernetes volume controller](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/controller/volume/persistentvolume/pv_controller.go#L767-L813) deliberately preserves a difference between the PV capacity and the claim's reported capacity during filesystem growth. The [claim API](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/api/core/v1/types.go#L721-L823) also records pending allocation and driver modifications.

## Read an existing workload

```sh
make kubernetes
export PATH="$PWD/bin:$PATH"
kubectl cmotion plan pod/postgres-0 -n data --to worker-02 --audit-volumes
kubectl cmotion plan statefulset/postgres -n data --to worker-02 --audit-snapshots
kubectl cmotion evacuate node/worker-01 --to worker-02 --all-namespaces --dry-run --audit-volumes
```

Every verified PVC/PV binding now includes `pods[].volumes[].claimState`. The check uses the PVCs and PVs already read by the planner. No additional credentials or write requests are needed. The native plan remains `executable: false`. Review every blocker, including the independent provider and single-writer requirements.

| Observation | What must agree |
| --- | --- |
| `requestedBytes`, `reportedBytes`, `volumeBytes` | Positive integral byte counts encoded as decimal strings. The PVC request may be smaller than the PV. The reported PVC capacity must cover it and match the PV. Zero represents an unusable or missing value. |
| `allocationObserved` and `allocatedBytes` | If storage allocation is reported, it must cover the request without exceeding the reported capacity. |
| `accessModesMatch` | The requested mode must be available. The PVC's observed set must match the PV's offered modes, ignoring order. Reject unknown or duplicate modes. |
| `resizeClear` | No outstanding resource status, legacy resize state or [PV pre-resize annotation](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/util/resize_util.go#L43-L47). |
| `conditionsClear` | All present conditions must be distinct and explicitly false. The report omits condition reasons and messages. |
| `modificationClear` and `attributes` | No active modify operation. Either all references to a [VolumeAttributesClass](https://kubernetes.io/docs/concepts/storage/volume-attributes-classes/) are absent, or the requested, current and CSI PV classes match. Only the comparison result is public. |
| `controllerHealth` | When available, project [controller health](https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/api/core/v1/types.go#L776-L850) without private driver messages. Known adverse or explicitly unknown conditions add a blocker. Future condition types are reported as `unrecognized`. No observation means `unreported`. Neither value establishes health. |

Driver observations can supply further checks. [CSI](csi.md) `ControllerGetVolume` uses bytes. [EBS](ebs.md) `DescribeVolumes` uses GiB. A claim can pass both size comparisons before the node filesystem has completed expansion. A matching provider result cannot remove a Kubernetes blocker.

## Migration and recovery

The experimental coordinator stores the claim comparison in the private migration decision and the owner record. Preparation, each transition, recovery, a subsequent move and every remaining volume in an evacuation must agree. The disposable profiles require an unchanged 1 GiB local or NFS claim or 128 MiB attached disk and no attributes class. The test driver rereads both local bindings or the CSI binding at storage checkpoints. A source mismatch after an irreversible eviction leaves the writer fenced.

[Snapshot and clone](snapshots.md) comparison also checks the current source and each copy. A smaller filesystem, changing claim or incomplete operation prevents the copy from qualifying. These are consistency checks of API observations. They cannot prove an application-consistent snapshot, a mount, the real on-disk filesystem size or absence of another writer.

If a comparison fails, check the claim, PV, resize controller and kubelet events. Wait for [volume expansion or its recovery](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#recovering-from-failure-when-expanding-volumes) to finish, then read both objects again. Do not edit claim status, remove a resize annotation, override an attachment or loosen a storage fence to obtain a passing result. Complete any active experiment with its original matching binaries. A new decision binary rejects older disk journals missing the claim comparison. Archived reports remain readable and do not receive retroactive credit for these checks.

## Live checks on the two local K3s workers

The two Docker Desktop ARM64 trials below each completed eight migrations and three deliberate rollbacks. Four migrations used storage. Across both trials the clients verified 47,487 writes, retried six connections before sending any bytes and detected no integrity failures. The median hold across all 16 moves was 7,445.1 ms. The largest request latency was 15,194.516 ms and the largest client gap was 15,216.297 ms.

| Storage move | Total ms | Hold ms | Recovery ms | Disk payload per pass in bytes |
| --- | ---: | ---: | ---: | --- |
| Local Redis to worker-b | 21,971.1 | 15,211.3 | 6,991.2 | 171125, 2875, 6875 |
| Local Redis to worker-a | 17,373.3 | 11,631.3 | — | 425750, 1875, 3750 |
| Dynamic NFS StatefulSet to worker-b | 19,250.2 | 12,347.3 | 6,293.7 | Reused share |
| Dynamic NFS StatefulSet to worker-a | 18,728.1 | 11,753.0 | 2,351.7 | Reused share |

The local source test lost the controller immediately after publishing the replicated directory. Recovery verified the rename and the original claims before releasing scheduling. The NFS test used ReadWriteOncePod with an exclusive export fence. Once all live migrations ended, the separate offline check verified the source, snapshot restore and clone had three distinct volumes, checked the three AOFs and replayed 5,088 writes in 17,232 ms including snapshot and clone operations. These replayed writes are excluded from the moving workload counts. The trials share a host kernel. They establish no behavior under physical worker loss or for other CSI implementations.
