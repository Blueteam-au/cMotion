# Compare kubelet mounts with the Pod and volume inventory

The [dedicated pair](ec2.md#storage-and-integrity) tested the two-worker audit on 12 storage moves and rejected a remaining stage in six trials.

A deleted Pod or an empty VolumeAttachment list can coexist with a mounted filesystem. The experimental Linux observer reads the mount namespace of one locally selected kubelet. The plugin compares observations with Kubernetes objects without touching the filesystem on a worker. The observer has no API client, network listener, runtime socket or mount operation. Use it only on trusted workers whose kubelet uses the standard root.

## Declarations that share a directory

Use `--audit-volumes` or a native `--include-volumes` preview. Distinct CSI handles can still reach the same files. The planner keeps handle and directory checks separate from kernel mount observations.

- Local PVs are compared against local and hostPath PVs and inline hostPath volumes. A PV pinned exclusively to other workers by name or hostname can use the same absolute path. The planner includes unscheduled Pods and treats unknown placement conservatively.
- The [NFS CSI node implementation](https://github.com/kubernetes-csi/csi-driver-nfs/blob/v4.13.6/pkg/nfs/nodeserver.go#L75-L134) builds its mount source from server, share and optional subdirectory attributes. The planner compares the resulting paths with other NFS CSI and in-tree NFS PVs and inline Pod references. It folds server names and attribute keys, normalizes IP addresses and directory separators and checks both directions of a parent-child relationship. It never performs DNS or filesystem lookups.
- A missing or ambiguous location, unresolved template or parent traversal blocks the comparison. The planner retains the exact handle comparison when metadata is incomplete. A derived NFS clone or restore also needs a distinct declared path for its metadata links to pass the [snapshot audit](snapshots.md).

`aliases` lists conflicting PV identities. `pathAudit.family` identifies local or NFS comparisons, `unresolved` counts unresolved locations, and `inlinePods` identifies conflicts in the requested Pod scope. PV inspection is cluster-wide. Inline comparison includes only the Pods returned for that scope. Raw server names, attributes and paths stay private.

These declarations are incomplete evidence of actual access. Alternate exports, bind mounts, multiple names for one server, unobserved clients, changed labels or substituted directories still require a separate backend fence and fresh worker observations. The lab checks the sole supported claim, PV, access mode, driver, registration, published attachment or export, other consumers and expected fence blocker before each queued move. An unexpected claim also blocks a memory-only owner.

## Collect one fresh record per worker

Build in the cMotion checkout. Select the Linux architecture for the workers. Install only the `cmotion-mounts` binary from `bin/native-runtime/linux-amd64/` on each worker using your normal trusted installation channel. No runtime configuration changes are needed.

```sh
make native-runtime NATIVE_ARCH=amd64
export PATH="$PWD/bin/native-runtime:$PATH"
kubectl config current-context
kubectl get nodes worker-a worker-b -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
```

On each worker, supply its own Node name and UID from the selected cluster. The example is for a K3s server with K3s managing the kubelet in its own process. Use the actual `k3s-agent` or `kubelet` service where applicable. The PID must be the kubelet process, not a service wrapper. Run from the same Linux mount namespace with permission to read that process's procfs links and mount table. Keep the output private. No kubeconfig is needed on the host for this command.

```sh
umask 077
pid=$(systemctl show --property=MainPID --value k3s)
cmotion-mounts inspect --node "${WORKER:?}" --node-uid "${NODE_UID:?}" --kubelet-pid "$pid"
```

Collect each command's stdout separately over a trusted channel. The records are unsigned. The checksum detects accidental edits and does not authenticate the sender. The worker name and UID are supplied by the operator. The [Node boot ID](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/nodestatus/setters.go#L225-L236) must match the local kernel. Node UID and boot together still cannot establish that the sender is trustworthy. Restrict access to the records and delete them after use. Fingerprints can correlate workloads and are unsuitable for public logs.

Use the same scoped kubeconfig to run **one** of these examples with fresh records. For a multi-node controller include every selected source and the destination exactly once.

```sh
cat worker-a.json worker-b.json | kubectl cmotion check pod/store-0 -n sales --to worker-b --mount-evidence -
cat worker-a.json worker-b.json | kubectl cmotion plan statefulset/store -n sales --to worker-b --mount-evidence -
cat worker-a.json worker-b.json | kubectl cmotion evacuate node/worker-a --to worker-b --all-namespaces --dry-run --mount-evidence -
```

A private regular file is also accepted. Only one evidence flag may use stdin. The flag enables the cluster-wide PV alias audit. Use the [inventory permissions](README.md#inspect-an-existing-workload). The planner rejects stale or partial input, repeated workers, UIDs or mount namespaces, unexpected workers and changes of boot. Each record must be at most 120 seconds old, at most five seconds ahead of the client and within 30 seconds of the others. The input limit is 8 MiB and 256 records.

## Interpret the result

The collector checks two complete reads of [mountinfo](https://man7.org/linux/man-pages/man5/proc_pid_mountinfo.5.html) within five seconds. A change of mount ID, backing device or unrelated mount between reads requires a new observation. It retains repeated mounts at the same path. Both the mount and superblock must permit writes. The root field for a [network namespace](https://github.com/torvalds/linux/blob/v6.18/fs/nsfs.c#L375-L389) can have the form `net:[inode]`. The mount target is a separate field. No device, backend address, options, raw boot ID, mount path or volume handle is written to the receipt.

| Result | Meaning |
| --- | --- |
| `mountsAudited`, `mountWorkers` | A complete set of worker observations was accepted. The worker keys bind name, Node UID, boot and mount namespace |
| `pods[].volumes[].mounts.matchesExpectedPaths` | One writable source publication matches the selected Pod UID, PV name and plugin. No competing known publication, conflicting stage or unclassified entry was found in the observed scope |
| `sourceStages`, `otherStages` | At most one matching writable CSI stage on the source. With live CSI receipts, both workers must agree on staging and the count must match. Read-only, non-source and alternate EBS provisioner stages conflict |
| `evacuation.mounts` | All recognized persistent publication and stage counts for the source, including unmatched and unclassified entries. A whole-node inventory requires no such mounts for `inventoryClear` |
| `executable` | Always false. Storage and runtime blockers remain even when every path matches |

A staging driver can prepare a volume without leaving a filesystem mount. The combined mount and driver check deliberately refuses that layout until a separate release check is available. A driver that skips staging must have no matching global mount. In either case the driver and Pod publication checks alone cannot prove backend fencing. See the CSI [stage](https://github.com/container-storage-interface/spec/blob/v1.11.0/spec.md#nodestagevolume) and [unstage](https://github.com/container-storage-interface/spec/blob/v1.11.0/spec.md#nodeunstagevolume) contracts.

The comparison follows the Kubernetes v1.34.1 [Pod volume directory](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/kubelet_getters.go#L161-L163), [CSI publication](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_mounter.go#L78-L86), [CSI staging](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_attacher.go#L543-L566) and [local volume](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/local/local.go#L467) layouts. It also recognizes in-tree NFS Pod mounts. [Block mapping](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/volume/csi/csi_block.go#L51-L56), subpaths, unknown plugins, nested and recognizable nonstandard volume layouts are unclassified. Ordinary projected, Secret, ConfigMap, downward API and emptyDir mounts are outside this storage check.

Only a standard `/var/lib/kubelet` root is supported. The observer verifies the directory layout but cannot prove that the process uses no alternate root. Another namespace, an extra bind outside the scanned hierarchy, an open descriptor after lazy unmount, a host writer or another cluster can be invisible. A path alone cannot establish the identity or contents of the medium. Repeat the observation at handoff. Require independent device, filesystem, driver, consumer and provider release evidence. Follow [CSI unpublish and unstage ordering](https://github.com/container-storage-interface/spec/blob/v1.11.0/spec.md#nodeunstagevolume). A clear inventory never authorizes a forced detach, source retirement or shutdown.

## Troubleshooting

- For a process or namespace error, verify the service PID, host mount view, permissions and standard kubelet root. A container with a private mount namespace cannot collect this view.
- For a changed table, wait for current kubelet mount operations to finish and collect both records again. Inspect worker clocks, boot and Node identity if the client rejects them.
- For an extra stage or publication, review kubelet, CSI node plugin and storage provider state. Keep the target gated while the writer or release is uncertain. Never remove a real mount manually to clear a plan.
- The stricter single-disk [lab protocol](architecture.md#worker-mount-evidence) accepts a direct publication or one verified [CSI staging mount](csi.md#staging-and-release-in-the-vm-lab) plus a publication. Synthetic checks and completed live tests are separated in [validation](validation.md).
