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
