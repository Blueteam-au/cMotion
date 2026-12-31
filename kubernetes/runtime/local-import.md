# Import a running Pod with a retained local claim

The first local import uses a standalone Redis Pod under the ordinary runc handler. The Pod, Service, both retained PVs and both ReadWriteOnce PVCs exist before installation of the Kubernetes RuntimeClass and the admission gate. The workers already have the containerd configuration and test binaries. The Pod stores a random 1 MiB catalog record on its local filesystem. Redis also has a process-only run ID. A successful move must preserve both.

## Which volume will the replacement use?

On the default K3s pair each filesystem has its own PV and claim. Both PVs specify the same absolute path in different worker filesystems. Each has an exclusive [PV node affinity](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#node-affinity) to its worker. The standby has no active directory before publication. The user explicitly names the other claim when inspecting the proposed replacement.

```sh
kubectl cmotion move pod/inventory-cache -n motion-runtime --to worker-b \
  --dry-run --include-volumes --audit-admission --standby-claim cmotion-worker-b
kubectl cmotion plan pod/inventory-cache -n motion-runtime --to worker-b \
  --audit-volumes --compare-reservation "$pending" --standby-claim cmotion-worker-b
```

The first command uses a [server dry run](https://kubernetes.io/docs/reference/using-api/api-concepts/#dry-run) and requires permission to create Pods. The second inspects a real, still-gated Pod by name. Both require cluster-wide visibility into Pods, PVCs, PVs, Nodes and VolumeAttachments. The tool expects exactly two retained, bound, equal-capacity filesystem claims, stable capacity and conditions, no storage class, no attachments, disjoint affinity and no competing users or path aliases. It repeats this inspection after admission. The report carries the two ordered pairs of object identities and versions. A match does not authorize storage publication.

The [replacement builder](../internal/replacement/standalone.go) requires one container, `restartPolicy: Never` and one writable `data` PVC mounted at `/data` without a subpath or propagation settings. It keeps the application spec, labels, annotations and effective hostname. It pins the running image, adds worker selection and migration gates, and changes the PVC name to the verified standby. The [scheduling gate](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-scheduling-readiness/) keeps the replacement unscheduled. Only that Pod UID may reference the standby claim. A changed admitted spec or changed version prevents release.

## How ownership moves

1. Before installing the RuntimeClass, record the original Pod, Service and container identities, execution layout, both bindings, source directory identity, open descriptor, position and digest of the original Redis append-only file. A second ordinary runc launch uses its own `emptyDir` for the cold control.
2. The qualified writer pauses for the initial and delta captures and resumes between them. The [replica worker](../cmd/cmotion-replica/main.go) checks the complete preload against the in-memory digest and verifies the subsequent Redis transaction bytes and rolling checksum at both ends. The [log verifier](../internal/localproof/aof.go) understands one DB 0 selection, one specific SET and the client's exact MULTI/EXEC history. It refuses rewrites, other keys and unexpected records.
3. The controller generates a destination object from a fresh source read through a private pipe. The journal binds the preview, admitted object, workers and storage to the transaction. The source still owns the only writable mount.
4. Hold traffic, confirm the application and AOF position, freeze the source and verify the last memory and storage deltas. Evict with a UID precondition, confirm retirement and wait until neither worker has a local mount. Follow the [interrupted rename protocol](architecture.md#interrupted-local-renames) to retire the old directory, then activate the verified target. Read both workers again before removing the gate.
5. The shim must observe the restored init process. Check its layout while stopped and through CRI after release. The original run ID, memory checksum, write chain, complete file list checksum, prefix, descriptor and offset must agree before publishing readiness. Require subsequent client progress and verify the active owner after the return evacuation.

Kubernetes [access modes](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes) alone cannot exclude a writer that already holds a mount. This experiment assumes exclusive worker administration, a dedicated directory on each worker and a surviving coordinator journal. A failed check after eviction requires forward recovery with the original evidence or manual intervention. Keep the writer held and preserve the journal and directories. Never recreate the source from its image or start a new writer to resolve an uncertain publication.

## Measured local handoffs

Four completed Docker Desktop K3s trials on ARM64 used application revision `990e927` and testing revision `efd31f2`. The migration controller lost its reply before retirement, after retirement, before publication and after publication in separate runs. The before-retirement run included two round trips. The workers shared a Linux kernel. Use the companion's `2026-12-31-local-native-local-import` CSV pair for these trials.

The four workloads completed 40 moves and 12 deliberate rollbacks through 37 native requests. The tests verified 151,869 application writes, including 35,324 on the imported Redis workload. The runs included 28 migration-controller interruptions, four receiver interruptions and eight interrupted request acknowledgements. No data integrity failure was detected. An earlier attempt stopped at the cold control because its temporary data mount differed from the source. It contributed no moves. The check now permits only the explicit local-pair mapping and still requires identical mounts by default.

| Measurement on the ten Redis moves | Result |
| --- | --- |
| Duration, median | 18,971.1 ms |
| Cutover hold, minimum / median / maximum | 9,607.2 / 11,183.7 / 12,376.7 ms |
| Largest client gap / request latency | 12,383.594 / 12,363.503 ms |
| Worst pre-copy request latency | 858.951 ms |
| Recovery time on the four interrupted moves, median | 6,115.1 ms |
| Memory checkpoint bytes, initial / delta / final | 67,673,921 / 19,898,409 / 30,720,683 |
| Storage payload bytes, initial / delta / final | 15,807,730 / 19,500 / 137,500 |
| Median final-to-initial memory ratio | 0.38165 |
| Median worker cores / median worker memory delta | 0.3793 / 84,436,992 bytes |

The figures use the coordinator hold and whole-worker sampling described in [timing and byte accounting](validation.md#timing-and-byte-accounting). The sum of the four final verified file offsets was 8,610,084 bytes. Offsets measure the retained file contents, while transfer totals include repeated passes and round trips. No move met the one-second or 500 ms target.

## Boundaries

The PVC and PV UIDs change across a move. Each binding stays on its original worker. Controller-owned volumes, arbitrary paths, raw block storage, independent writers, unsupported Redis layouts, ordinary node failure and partitions fall outside this profile. A local directory in the disposable worker exercises filesystem semantics. It does not qualify a production disk or prove durability after power loss.

The [single-claim experiment](affinity.md) uses [mutable PV node affinity](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#updates-to-node-affinity) as an opt-in alpha feature starting with v1.35. The [v1.35 API validation](https://github.com/kubernetes/kubernetes/blob/v1.35.1/pkg/apis/core/validation/validation.go#L2130-L2133) gates changes to an existing affinity. Even on a supporting cluster, consumers can see cached placement. Any path retaining the same claim must independently exclude old users, verify both directories, pin the new worker and wait for a fresh placement decision.
