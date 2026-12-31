# Inspect the live CSI plugin on both workers

Use this optional check when the API objects alone cannot answer whether the worker plugins agree. The observer has its [own Go module](../csi/go.mod). The normal binaries, workloads, plugin and operator do not link the CSI or gRPC client. No DaemonSet, RBAC grant, remote endpoint or driver change is required.

## Build and collect

Use trusted Linux workers and a private local directory. Access to the socket itself can confer storage administration privileges. Keep it on the worker. Never expose it over TCP or mount it into an application. Use an existing authorized maintenance channel and install only the observer binary and its accompanying license and notices. From the checkout run

```sh
make check-csi native-csi NATIVE_ARCH=amd64
make native-csi NATIVE_ARCH=arm64
```

The binaries are under `bin/native-csi/linux-ARCH/`. The default node socket is `/var/lib/kubelet/plugins/DRIVER/csi.sock`. The [NFS driver manifest](https://github.com/kubernetes-csi/csi-driver-nfs/blob/v4.13.6/deploy/csi-nfs-node.yaml#L50-L60) registers a different directory. For that driver, run on each worker with its actual Kubernetes name, for example

```sh
umask 077
cmotion-csi node --node worker-a --driver nfs.csi.k8s.io \
  --socket /var/lib/kubelet/plugins/csi-nfsplugin/csi.sock > worker-a.json
```

Collect `worker-b.json` on worker B with `--node worker-b`. Use a matching pair for every CSI driver of the selected workloads. Transfer the output privately to the inspection host. Keep the exact JSON encoding and combine the files without reformatting.

```sh
umask 077
cat worker-a.json worker-b.json > observations.jsonl
kubectl cmotion check pod/db-0 -n app --to worker-b \
  --csi-evidence observations.jsonl --audit-volumes
```

The flag also works with a native `plan`, `move --dry-run` and `evacuate node/NAME --dry-run`. It implies a full PV alias scan. It accepts a regular file or `-` for stdin. At most one evidence flag may read stdin. Combine it with [mount inspection](mounts.md), [snapshot inventory](snapshots.md), and applicable [provider observations](ebs.md). Keep all files private. A digest of a predictable ID may still allow identification.

### Optional statistics for a mounted filesystem

On the source, run the observer in the kubelet's mount namespace, using a trusted host process that can read kubelet metadata. Collect [mount observations](mounts.md) for the workers at the same time. Supply the Node UID, Pod UID and **PV name** from a fresh Kubernetes inventory. Use one compact JSON object per selected PV from this driver on this source, up to 128. The node socket, kubelet metadata and mount table are local. Never put volume handles or arbitrary paths in this input.

```sh
umask 077
printf '{"podUID":"%s","pv":"%s"}\n' "$pod_uid" "$pv_name" |
  cmotion-csi node --node worker-a --node-uid "$node_uid" --volume-stats \
    --driver nfs.csi.k8s.io --socket /var/lib/kubelet/plugins/csi-nfsplugin/csi.sock \
    > worker-a.json
```

Use the ordinary identity observation on the idle destination. Combine both CSI files as above. From the inspection host run

```sh
kubectl cmotion plan pod/db-0 -n app --to worker-b --audit-volumes \
  --csi-evidence observations.jsonl --mount-evidence mounts.jsonl
```

The [observer](../csi/health.go) requires one exact writable filesystem publication, checks the [kubelet's v1.34.1 metadata](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_mounter.go#L244-L258) in the sibling `vol_data.json` and sends the local handle and published path to [NodeGetVolumeStats](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L1410-L1462). The pinned kubelet [writes a compact string map](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_util.go#L52-L67). This layout is an implementation detail. Nonstandard roots, symlinks, block devices, SELinux mount contexts, ambiguous mount tables or unexpected serialization require separate qualification. The observer rejects a different mount view or handle on recheck. Only use it on trusted hosts, with a trusted driver and no competing node administrator.

`volumes[].csi.nodeStats` contains `matchesPublication`, `reportsBytes`, `reportsInodes` and `condition`. The planner binds the observation to the exact Pod UID, PV name, handle, Node UID, boot and mount namespace, with a maximum 30 second skew from the corresponding mount reading. Missing or extra observations for a sampled driver and source stop the comparison. An abnormal condition or inconsistent publication blocks the plan. A driver advertising `VOLUME_CONDITION` must supply the condition. Otherwise the strict profile requires reported usage units and returns `unreported`. The [NFS implementation](https://github.com/kubernetes-csi/csi-driver-nfs/blob/v4.13.6/pkg/nfs/nodeserver.go#L253-L323) can cache usage by handle. Its totals can describe the entire export. The observer discards amounts and provider messages. Never infer PVC size, writer release or application integrity from usage or a normal condition.

On refusal, compare Pod, claim, PV and worker UIDs with fresh objects. Confirm `GET_VOLUME_STATS` support, the driver's exact Unix socket and the standard kubelet publication. After an unpublish, the old Pod must fail this query even if the provider has cached data. Do not create a path or mount a second copy to make the query pass.

### Optional controller view

Where the driver actually exposes a controller service, collect a single additional receipt per driver on that approved endpoint. The [pinned NFS implementation](https://github.com/kubernetes-csi/csi-driver-nfs/blob/v4.13.6/pkg/nfs/nfs.go#L111-L122) also serves controller capabilities on the node socket. This checks what that implementation advertises. It does not check another controller Pod's liveness or verify completion of a snapshot operation.

```sh
cmotion-csi controller --driver nfs.csi.k8s.io \
  --socket /var/lib/kubelet/plugins/csi-nfsplugin/csi.sock > controller.json
cat worker-a.json worker-b.json controller.json > observations.jsonl
```

For another driver the controller default is `/csi/csi.sock`. Only an already accessible local socket in this location or under a single plugin directory is accepted. Symbolic links, arbitrary paths and URLs are rejected. Never deploy a new privileged workload just to reach the socket.

For a driver supporting both `GET_VOLUME` and `LIST_VOLUMES_PUBLISHED_NODES`, add `--volume-ids` to the controller command to read up to 128 exact PV volume handles on stdin, one per line. Use only the distinct handles of the selected volumes of that driver. Keep them out of logs and shell arguments. This issues two reads per selected handle. It never uses `ListVolumes`, supplies credentials, or requests any publish, mount, stage, snapshot, clone or modification. Check the [CSI controller capabilities](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L1123-L1188) and the [ControllerGetVolume contract](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L984-L1016). The RPC is alpha. The pinned NFS plugin lacks these two capabilities. Omitting the flag leaves publication information absent.

## Interpret the result

When a selected `ControllerGetVolume` result is available, compare `volumes[].csi.publication.capacity` to the [claim and PV state](claim-state.md). `matches-pv` requires an exact positive size in bytes. `mismatch` adds a blocker. [CSI permits zero for unknown capacity](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L505-L510), for example on an NFS export. That value is reported as `unknown` and blocks a requested attached-disk comparison. Shared storage still needs independent fencing. A negative size or a change during sampling invalidates the observation. Older receipts with no size can be collected again. The controller's capacity cannot verify that a mounted filesystem has finished growing.

The observer probes twice and compares two complete projections using one connection with a ten-second deadline. It reads plugin identity, version and capabilities and the selected node or controller service. A false readiness response, conflicting projection, unsupported requested RPC or socket change aborts collection. Per [CSI Probe](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L296-L317), omitted readiness on a successful call means ready.

* `csiAudited` means the observations covered the selected scope. It does not indicate approval. A missing, duplicate, foreign, expired, future or malformed receipt stops the inspection. Use synchronized clocks. The maximum age is two minutes with five seconds of positive clock allowance. Receipts include a checksum for editing errors and have no signature. Trust their origin separately.
* Each CSI volume compares [NodeGetInfo](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L1661-L1698) with its CSINode driver ID and allocatable count, topology keys and the corresponding Node labels. A zero maximum means no limit reported by the driver. The planner checks the plugin version and three node capabilities on both workers, covering staging, single-node multi-writer access modes and volume mount groups. Other capabilities are outside this comparison.
* Optional controller flags describe support for publish, snapshot, clone, single-node access modes, volume lookup, published node IDs and volume condition. The planner flags disagreement between publish capability and the driver's attach requirement. A supplied volume report must match its handle. For a single writer the planner expects only the source on an attaching controller and no controller publication on a non-attaching one. An abnormal condition or an unexpected set adds a blocker. Missing controller observations remain unknown.
* A blocker requires investigation. Check whether either worker re-registered, a driver rollout changed the reported capabilities, an attachment is still pending, or the topology/limit is stale. Repeat the entire observation. Do not edit a receipt to make a comparison pass.

A provider may report stale or additional nodes. No positive result, empty list, access mode or snapshot class proves that data is consistent or the previous writer has relinquished access. The read-only plan stays `executable: false`. General CSI handoff still requires a qualified backend release protocol and a separate check of every mount and external writer.

## Staging and release in the VM lab

The isolated guest plugin implements two layouts for the same 128 MiB ext4 disk. A direct driver mounts the device at a single Pod publication. With `CSI_STAGE=1` both workers advertise `STAGE_UNSTAGE_VOLUME`. Kubelet calls [NodeStageVolume](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_attacher.go#L311-L372) before [publishing](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_mounter.go#L181-L204). The driver binds the staged filesystem to one Pod. It checks the exact disk serial, size, filesystem root, mount options, driver, hashed handle and kubelet paths. A second publication, a foreign mount, or an attempt to unstage before unpublish fails. Retries of an already completed operation preserve the current writer.

Run from the cMotion checkout on an isolated ARM64 host with the [VM prerequisites](README.md#crossing-independent-kernels). Use a new private output directory per invocation. Set `ACCESS_MODE=ReadWriteOnce` for the other permitted mode. Omit `CSI_STAGE=1` to audit the direct layout.

```sh
CMOTION_SRC="$PWD" GUEST_MEMORY_MIB=1536 ATTACH=1 AUDIT_MOUNTS=1 AUDIT_CSI=1 \
  CSI_STAGE=1 ACCESS_MODE=ReadWriteOncePod LOCAL_API=1 DIRECT_CRI=1 \
  AUDIT_OCI=1 AUDIT_ROUTES=1 RESTORE_CRASH=1 \
  ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-staged
python3 -B ../cMotion-testing/tests/runtime/report.py /tmp/cmotion-vm-staged
```

The plan compares the controller capability and both node identities, topology, limit and staging capability with the API and mount receipts. The journal binds the stage using a private path digest. The provider separately verifies both kernel views, the block graph and the same filesystem across the handoff. The gated replacement cannot run while the old node holds the medium. At `Detached` and again at `AllowingAttach` both readings must be empty. A fresh attachment UID, expected global and Pod paths and the original data must be present at the destination. The evacuation queue counts a matching stage only while that member still occupies the source.

A missing advertised mount, another mount of the device, an unexpected path or a provider whose release cannot be verified leaves the move fenced. Inspect the private plan, journal and worker events. Do not force a detach or clear the gate manually. The CSI [stage](https://github.com/container-storage-interface/spec/blob/v1.11.0/spec.md#nodestagevolume) and [unstage](https://github.com/container-storage-interface/spec/blob/v1.11.0/spec.md#nodeunstagevolume) RPCs describe node preparation and teardown. Drivers with a different layout or no independent backend fence remain inspection-only. The guest fixture does not qualify production EBS, Ceph or arbitrary drivers.

## Measured publication checks on the local pair

Two 30 December 2026 Docker Desktop runs used the upstream NFS v4.13.6 node driver and a dedicated NFS server. The [decision ledger](../cmd/cmotion-decision/node_stats.go) pins the worker, provider handle fingerprint and plugin version. It requires fresh matching samples at preparation, eviction, restore, commit decision, publication and final commitment. A separate observation before granting access must reject the retired Pod. The shared-kernel lab cannot establish behavior on separate physical workers, general CSI drivers or external NFS clients.

| Static claim | Verified StatefulSet writes | Outbound hold | Return hold | Retired Pod refusal, out and back |
| --- | ---: | ---: | ---: | ---: |
| ReadWriteOnce | 5,066 | 11,753.6 ms | 13,136.8 ms | 74.9 and 88.9 ms |
| ReadWriteMany | 5,252 | 12,850.7 ms | 12,365.4 ms | 76.3 and 96.4 ms |

The controller died after export revocation on each outward move and after restore on the return. Each move preserved the process witness, write sequence, file descriptor, offset and AOF digest. The four moves had a median duration of 19,300.25 ms and a maximum client gap of 13,148.795 ms. The second trial also killed the controller before eviction, resumed the original process on the same claim, then committed both moves. No integrity failures were detected. A pilot failed before eviction because the ledger rejected appending a fresh phase and the test did not collect rollback statistics. The lab was destroyed with the writer still held. That attempt is excluded.

Reproduce with `NODE_STATS=1 AUDIT_CSI=1 AUDIT_MOUNTS=1 CSI=1 DYNAMIC=0 LOCAL_API=1 DIRECT_CRI=1 AUDIT_OCI=1 AUDIT_ROUTES=1 RESTORE_CRASH=1` in the matching testing checkout. Add `ACCESS_MODE=ReadWriteOnce` or `ACCESS_MODE=ReadWriteMany STATS_ROLLBACK=1` and run `tests/runtime/local.sh` with a new output path. Verify the private directory with `python3 -B tests/runtime/report.py`. See the companion `tests/runtime/README.md` for prerequisites, timing boundaries and CSV evidence.

## Verify a selected disk through ControllerGetVolume

On the disposable VM pair, `AUDIT_PUBLICATION=1` adds a read-only CSI controller check to `CSI_STAGE=1 AUDIT_MOUNTS=1 AUDIT_CSI=1 ATTACH=1`. It is also compatible with the [attached request](requests.md#move-an-attached-statefulset-disk) and [existing controllers](controller-import.md#import-a-staged-disk-on-independent-workers). The controller socket is private to worker A, including during the return migration. The fixture accepts just the designated volume. The observer passes its handle on stdin. The receipt contains the handle digest and node digests. Raw receipts belong in the private run directory.

The driver advertises [GET_VOLUME and LIST_VOLUMES_PUBLISHED_NODES](https://github.com/container-storage-interface/spec/blob/v1.11.0/spec.md#controllergetvolume). It omits volume enumeration. In the pinned [external-attacher v4.10.0](https://github.com/kubernetes-csi/external-attacher/blob/v4.10.0/cmd/csi-attacher/main.go#L345-L354) periodic list reconciliation depends on both the separate LIST_VOLUMES capability and published-node support. Looking up this disk does not change that reconciliation mode. The driver offers no volume condition. A missing condition from this driver provides no information about health.

| Journal phase | Expected publication |
| --- | --- |
| Preparing, Evicting, any safe rollback | One source node |
| Detached, AllowingAttach | Empty node list, unchanged capacity |
| Restoring, Commit, Publishing, Committed | One destination node |

The [decision check](../cmd/cmotion-decision/controller_volume.go) pins the observation mode for the lifetime of the owner. Each fresh sample must identify the same driver, version, volume, 128 MiB capacity and expected node set. Sample after each corresponding mount observation and within 30 seconds on the controller worker. Checksum, timestamp and response stability checks apply independently. Replaying the pre-crash detached observation on recovery fails. The evacuation queue also requires an exact publication comparison while this workload is pending.

The guest plugin checks the same real device that the private provider controls. These two views share a failure domain. A controller response cannot authorize a writer or replace the verified exclusive device, filesystem and mount checks. [CSI](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L923-L939) even permits extra node IDs in this result. This single-writer profile refuses such a result. An ambiguous answer, stale response or missing capability stops the handoff. No list, forced detach or attachment deletion is attempted.

## Recover a lost grant acknowledgement

An attach operation and permission to attach are separate. A disposable provider with `PIN_GRANT=1` accepts exactly one [conditional grant](../internal/csifence/grant.go) for a detached disk generation. The migration must have a [native request](requests.md#move-an-attached-statefulset-disk), the staged guest profile and the selected controller audit. The scheduler gate remains closed until the [decision ledger](../cmd/cmotion-decision/attach_grant.go) can reconcile the grant. No generic CSI RPC offers these lab-specific conditional semantics.

1. From the original publication and the vacant provider observation, derive the transaction, medium key, detached generation, destination registration and worker, old and replacement Pod UIDs, prior attachment UID and claim, volume and driver UIDs. Journal this intent at `AllowingAttach`.
2. Verify both workers are still empty and that the one gated replacement remains unscheduled. Use exclusive creation and durable readback. A receipt for another migration or recipient is a conflict, even if the generation and worker match.
3. After interruption, revalidate the admitted replacement, original retirement and current vacancy. An absent grant permits one conditional creation. A complete, exactly matching grant can be confirmed without replacement. A partial file, ambiguous provider operation or changed observation blocks progress. Never edit or remove a stale grant. Older protocols without conditional grants require inspection at this phase.
4. At `ReleasedStorage`, before releasing the gate, require the same empty provider observation, fresh kernel mount inventories and a ninth selected controller observation. The provider independently checks the scheduled Pod UID, sole consumer, worker registration, unchanged binding and new pending VolumeAttachment before exposing the device. Attachment and mount verification, memory continuity, storage checksums and final route checks remain mandatory.

The test interrupts only the migration coordinator. Its supervisor, API server, private grant directory and QEMU processes stay available. A lost provider, uncertain hotplug or unavailable source remains unresolved. These checks qualify the fixture's private device and provider only. Do not infer EBS, Ceph or arbitrary CSI driver support from this test.

## Bind a mount to one Pod UID

A worker identity alone permits more than one Pod on that worker. In the current `PIN_GRANT=1` guest trial, the provider chooses the sole initial StatefulSet claimant, then pins each subsequent attachment to the replacement authorized by the grant. It returns the same worker and claimant on every successful replay of that attachment. Removal clears the claimant. The [CSI publish context](https://github.com/container-storage-interface/spec/blob/v1.11.0/csi.proto#L773-L784) must be opaque to the orchestrator, immutable and safe to cache. These two fields contain no credentials.

Kubelet obtains this context for [staging](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_attacher.go#L276) and [Pod publication](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_mounter.go#L181-L188). The private node plugin checks the worker and context before staging. At publication it also requires the exact authorized UID in the kubelet target path. A second Pod on the same node cannot use that context to mount its own path. The [ownership checks](../internal/csifence/fence.go) require the source UID, an interval with no claimant, then the new UID on a different attachment. The journal refuses to drop the check on a subsequent move.

This assumes trusted kubelets, a fixed path layout and control of the entire driver. The context is neither secret nor a signed capability. Do not parse arbitrary drivers' attachment metadata or infer a backend fence from a target path. The controller and node must implement a common contract and still verify the actual device, mounts and storage contents.

See [live guest measurements and reproduction](disk-stage.md) for both access modes, worker cleanup times, full database comparisons and the unresolved earlier checksum mismatch.
