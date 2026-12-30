# Inspect CSI snapshots, restores and clones

Check the [source claim and each derivative](claim-state.md) for a pending resize or driver operation. A copy must have a stable, consistent filesystem capacity as well as sufficient restore size. The report preserves a copy's `claimState` when its binding is valid, even if other checks fail.

The [dedicated pair](ec2.md#storage-and-integrity) used three access modes and verified nine snapshot and copy inventories with real NFS CSI objects after the writer stopped.

Use the optional audit to trace existing [dynamic snapshots](https://kubernetes.io/docs/concepts/storage/volume-snapshots/) and same-namespace [PVC clones](https://kubernetes.io/docs/concepts/storage/volume-pvc-datasource/) from the CSI filesystem claims of a selected Pod, Deployment, StatefulSet or worker. The plugin reads existing objects. It cannot create a backup, quiesce an application or grant a storage handoff.

```sh
make kubernetes
export PATH="$PWD/bin:$PATH"
kubectl config current-context
kubectl cmotion plan pod/store-0 -n sales --to worker-b --audit-snapshots
kubectl cmotion move statefulset/store -n sales --to worker-b --include-volumes --dry-run --audit-snapshots
kubectl cmotion evacuate node/worker-a --to worker-b --all-namespaces --dry-run --audit-snapshots
```

## Scope and permissions

`--snapshot-classes` remains a class discovery option. `--audit-snapshots` also enables class discovery and the PV alias audit. With selected CSI claims, the caller needs these extra permissions in addition to the [regular inventory reads](README.md#inspect-an-existing-workload).

| API resource | Access | Reason |
| --- | --- | --- |
| PersistentVolumes | Cluster-wide list | Resolve original and copied claims and detect known handle aliases and [overlapping NFS paths](mounts.md#declarations-that-share-a-directory) |
| VolumeSnapshotClasses | Cluster-wide list | Resolve the class, driver and deletion policy |
| VolumeSnapshots | List in the selected namespace, or across namespaces for a whole worker | Find snapshots whose source is a selected claim in that namespace |
| VolumeSnapshotContents | Get each referenced cluster-scoped name | Check the reverse reference, original disk, time, size and readiness |

List access exposes the full resources to the calling identity. The plugin does not request Secrets or print class parameters, raw handles or backend error messages. The audit never lists all VolumeSnapshotContents. Missing permissions, incomplete lists, ambiguous identities or a failed lookup abort the read. API calls are sequential observations. Recheck after reconciliation or any identity change.

## Read the report

`snapshotsAudited` indicates that the plugin read a CSI snapshot inventory. Open `pods[].volumes[].snapshotAudit` for the results. Empty arrays mean there were no matching objects in scope. A missing audit can also mean the claim did not resolve to a bound CSI filesystem. Inspect the volume blockers first.

- `snapshots[].ready` requires ready flags and no reported error on both sides of a matched binding. A nonzero `unverified` count flags inconsistent or missing evidence.
- `snapshots[].linksMatch` additionally requires matching class, driver, retention policy, filesystem mode, source volume handle and object lifetimes. The snapshot must name the content. The content must refer back to the snapshot's namespace, name and UID. The [API types](https://github.com/kubernetes-csi/external-snapshotter/blob/v8.4.0/client/apis/volumesnapshot/v1/types.go#L126-L167) require this two-way check. Deleting objects, group snapshots and missing source mode are unverified. The audit checks for repeated snapshot handles only among the contents it read.
- `createdAt` and `restoreBytes` require agreement across the two status formats. The [snapshot controller](https://github.com/kubernetes-csi/external-snapshotter/blob/v8.4.0/pkg/common-controller/snapshot_controller.go#L1108-L1164) converts integer nanoseconds to a Kubernetes time and bytes to a quantity. The audit accepts whole-second precision in the snapshot but compares any supplied fraction exactly. A missing or zero size cannot establish required capacity.
- `copies[]` covers direct same-namespace PVC clones and restored claims referencing the selected snapshots. The plugin reconciles the [dataSource and dataSourceRef fields](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/api/core/v1/types.go#L552-L594), the new binding, driver, access mode, distinct handle, requested bytes and PV capacity. A restored claim inherits any uncertainty in its snapshot. A copy may have an independent storage class. Cross-namespace sources, custom populators, pre-provisioned snapshots and recursive copy histories are outside this audit.

A matching record is a statement about the observed metadata. The snapshot request names the PVC without pinning its historical UID. Comparing the current disk handle and rejecting objects created after their purported children helps detect reuse. Equal timestamps, recreated names and alternate handles for the same backend can still hide ambiguity. The audit cannot establish a consistent database checkpoint, an exclusive writer, the actual restored bytes or a final delta after the snapshot. It leaves the storage and execution blockers in place.

## Validation and diagnosis

The real kubectl smoke test in the companion checkout uses a read-only loopback API. Run `CMOTION_SRC=../C4-Migrate make test-planner`. The optional dynamic NFS exercise runs only inside the disposable cluster and stores the three inventories privately. It retires the writer, holds the replacement at a scheduling gate and checks both the copied files and an application replay separately. See the [validation report](validation.md) for which revisions have live evidence.

If content is missing or a copy remains unverified, check snapshot controller status, the bound content reference, driver registration, source volume mode and available capacity. Recheck the original claim UID and the time the class and snapshot were created. Keep the writer fenced while ownership is unknown. Do not recreate a snapshot, change a deletion policy or repoint a PV to satisfy this check.
