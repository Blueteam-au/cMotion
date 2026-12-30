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
