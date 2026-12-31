# Native Kubernetes migration on two EC2 workers

On 30 December 2026 UTC, 22 complete trials on a disposable pair produced **216 committed moves, 68 intentional rollbacks and 558,842 verified writes**. Replay of the completed journals detected no integrity failures. Six incomplete attempts are described [below](#failed-or-excluded-attempts). These are development builds on one pair. They do not establish a production success rate.

The median application hold was **5,434.35 ms**. The fastest was 872.7 ms. Eight holds were below a second, six were strictly below 999 ms and none was below 500 ms. Only five moves had a maximum client acknowledgement gap below a second. The [earlier Docker and Compose results](../validation.md) included 82 commits and a final-build median of 987 ms. Keep those numbers, the [supervised lab](../native/validation.md) and the [local runtime series](validation.md) separate. Workload, controller, failure injection and traffic paths differ.

See the [31 December standalone speed trials](speed.md) for 512 MiB and 1 GiB Redis measurements, smaller comparisons and the sources of tail latency. Those tests exclude storage and controller handoffs.

## Environment and acceptance criteria

- Two dedicated x86-64 `m7i.2xlarge` instances, 8 vCPU and 32 GiB each, same zone, independent Debian 13.8 kernels `6.12.122+deb13-cloud-amd64`, systemd and cgroup v2. The encrypted root volumes also hosted the test data. No paid storage service or additional application disks were provisioned.
- K3s `v1.34.1+k3s1`, containerd `2.1.4-k3s2`, runc `1.3.1`, CRIU `4.1.1`, GNU tar `1.35`, Flannel VXLAN. Worker A also hosted the control plane, trial driver and clients. A pinned SSH connection joined the two workers. The additional containerd handler was present before the applications started.
- All trials used [the restore-only runtime](architecture.md) and fresh Kubernetes UIDs. Standard runc ran the original processes. The destination kubelet created a sandbox and container. cMotion supplied the restored PID 1 to the new containerd shim. The test required matching process witnesses, cgroup and CRI identity, a verified owner, a working Service, monotonically checked writes and explicit retirement of the old UID. The standalone process also had to reach a clean Kubernetes termination at the end.
- The primary clients verified 548,081 writes. A second container in the regular and sidecar trials accounted for another 10,761. The 3,784 SQL writes and 1,343 writes during tracked memory passes are subsets. Thirty-seven connection attempts were retried before sending application bytes. Ambiguous writes and continuity changes are fatal. The normal relay opens a backend connection per operation. Only the [dedicated socket trial](#established-connection) tested the same established Service flow.
- Every outbound leg moved four or six workloads individually to B. Each return leg was a cordoned, all-namespace evacuation of the test workloads to A, one owner change at a time. There were 26 successful return evacuations. Work on A, including the API server, continued throughout. This does not demonstrate simultaneous evacuation, control-plane migration or maintenance of a node with unknown tenants.

## Results

Milliseconds, successful moves unless stated otherwise. The percentile is the nearest ranked observation at 95%. The [timing definitions](validation.md#timing-and-byte-accounting) distinguish total, relay hold, acknowledgement gap, recovery and pass intervals.

| Measurement | Count | Minimum | Median | p95 | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| End to end | 216 | 7,013.5 | 9,982.85 | 14,130.7 | 24,649.0 |
| Application hold through first verified response | 216 | 872.7 | 5,434.35 | 9,187.6 | 17,177.5 |
| Longest client acknowledgement gap | 216 | 878.940 | 5,447.827 | 9,189.808 | 17,175.294 |
| Maximum request latency | 216 | 858.796 | 5,427.585 | 9,169.682 | 17,155.168 |
| Maximum pre-copy request latency | 216 | 84.150 | 286.170 | 376.148 | 646.351 |
| Time to ContainersReady observation | 216 | 330.2 | 1,023.65 | 1,823.3 | 2,590.3 |
| Forward recovery to response | 98 | 419.0 | 2,015.8 | 6,622.8 | 10,296.0 |
| Rollback to response | 68 | 328.7 | 350.3 | 850.6 | 3,066.5 |
| Evacuation queue recovery | 22 | 881.8 | 1,439.7 | 1,910.6 | 2,355.7 |
| Whole return evacuation | 26 | 43,125.8 | 51,033.85 | 76,309.1 | 81,051.1 |

CPU samples combine both workers, including the coordinator, clients, cluster and any storage daemon. The baseline median was 0.2382 cores across 22 three-second samples. Mean cores consumed during each move ranged from 0.8329 to 2.0079 with a median of 1.19135 and p95 of 1.7265. Memory use changed by a median of +21,299,200 bytes between the start and end of a move, range −87,027,712 to +270,532,608, p95 +102,600,704. These observations measure host activity and signed memory change. They cannot isolate incremental CPU cost or peak RSS.

### Transfer and convergence

| Bytes across commits | Initial | Second | Final |
| --- | ---: | ---: | ---: |
| New checkpoint blocks and descriptors | 938,681,936 | 155,239,498 | 277,028,685 |
| Checkpoint transport frames | 161,636,584 | 20,903,651 | 38,220,345 |
| Local disk data | 37,993,754 | 341,247 | 503,020 |
| Local disk transport frames | 51,529,948 | 1,148,169 | 1,364,636 |
| CRIU page images, 72 tracked moves only | 783,351,808 | 75,186,176 | 116,269,056 |

The median ratio of final to initial logical checkpoint bytes was 0.2138, range 0.0525–0.8540. The final layer often grew after the second pass. Frames include protocol and serialization costs, with compression where used. Totals count one accepted transfer per layer. They exclude rejected partial frames, duplicate recovery sends, SSH overhead, additional hops and NFS I/O. Shared-volume reuse has no replicated disk payload.

Seventy-two commits used real [CRIU pre-dumps](architecture.md#memory-pre-copy). Median capture times were 135.75, 126.65 and 175.3 ms. Median transfer times were 208.95, 123.8 and 103.15 ms. The other moves used two independent leave-running checkpoints with a short client hold for each pass. Both paths used a final checkpoint with the source fenced. A failed incremental capture cannot select the other mode.

### Existing Pods and controllers

Eighteen moves traced their execution to an application **Ready before creation of the RuntimeClass and admission service**. This group includes the return moves of the same processes. Only the initial source for each process predates those resources. The installer already configured the additional runtime name on both workers. No live reconfiguration of an arbitrary existing cluster was attempted.

Ten were moves of the standalone `inventory-cache` Pod. The unmodified Redis server used a non-default container name, application label, annotation, environment, memory limit and TCP keepalive. Persistence was off. Random data was generated inside the original container. Its length and digest, the Redis-generated run ID, hostname, normalized Pod spec digest, original task identity and Service UID had to agree across replacements. The driver stored no replayable copy of the key in the owner record. One trial followed the same process across four consecutive moves.

The other eight moved all four original members of a two-replica Deployment and two-replica StatefulSet out and back. A separate random 1 MiB key distinguished each process. The test also checked an immutable ConfigMap mount, original ReplicaSet or StatefulSet UID, controller UID, admission identity, Pod revision, stable Services and per-member routing. The Deployment fixture assigns a slot to each replica before client traffic. These eight holds ranged from 6,771.6 to 9,151.0 ms. Across the whole series, 112 controller moves used the admission protocol.

### Matched 4 MiB catalog

Both modes began with a fresh stock Redis process, 4 MiB of random resident data, the same configuration and the same fault schedule. Data contents and timing varied. Values below are for the imported Pod only.

| Mode and destination | Initial / second / final frame bytes | Peak request during pre-copy (ms) | Hold (ms) | Longest client gap (ms) |
| --- | ---: | ---: | ---: | ---: |
| Tracked to B | 5,058,150 / 89,887 / 123,147 | 101.819 | 3,950.6 | 3,951.663 |
| Full to B | 5,053,413 / 136,250 / 478,352 | 282.738 | 4,356.8 | 4,374.739 |
| Tracked to A | 5,025,592 / 84,803 / 113,241 | 86.131 | 3,864.1 | 3,865.419 |
| Full to A | 5,053,056 / 137,835 / 171,640 | 327.200 | 3,798.6 | 3,803.598 |

During the two live passes on the tracked outbound move, 18 and 8 writes were acknowledged. On return the counts were 23 and 11. Peak pre-copy request latency and final frame size were lower in these samples. The return hold was slightly longer with tracking. Two observations per mode cannot establish a general downtime benefit.

### Controller and kubelet timing

The median interval from Frozen to Restoring was 2,968.9 ms for 56 Deployment members and 3,536.3 ms for 56 StatefulSet members, including their storage cases. For the two standalone workload groups it was about 40 ms. Controllers must safely evict and recreate a member before restore. A prepared standalone sandbox can avoid much of that wait. This distinction matters when deciding whether smaller checkpoint frames will help.

The tested [kubelet relist interval](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/kubelet.go#L186-L200) and [GenericPLEG observation](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/pleg/generic.go#L219-L244) motivated a separate timing experiment. Before holding traffic, the client observed a change in the destination's relist count and delayed cutover while writes continued. This is a timing hint only. The 24 aligned standalone moves also used a dedicated Service selector, a direct CRI application check, tracked pre-dumps and the [single-use release](architecture.md#single-use-release-and-concurrent-verification). Eight overlapped final transfer with the frozen-runtime check, waiting for both to finish. No gate used the metric as a readiness or ownership decision.

Median alignment wait was 912.05 ms, included in total duration. Median hold for those 24 moves was 1,312.9 ms and median maximum acknowledgement gap was 1,329.848 ms. This group contained all eight sub-second holds, including one on the return evacuation. The fastest was a Memcached move to B with an 891.342 ms client gap. Only five client gaps came in below a second. Several settings changed across builds. The measurements cannot isolate the contribution of alignment alone.

### Storage and integrity

| Qualified workload | Evidence | Holds (ms) |
| --- | --- | --- |
| Redis on two local PVs, complete captures | Distinct retained claims and directory identities, verified ownership after an interrupted publish | 9,534.3 and 9,187.6 |
| Redis on two local PVs, live prefix transfer | Complete acknowledged AOF transactions only, interrupted before source retirement, 10 writes during disk passes | 9,061.0 and 9,490.2 |
| PostgreSQL 17 on two local PVs | 3,784 verified SQL writes, session and advisory lock, open descriptor and offset, relation and offline page checks, controller lost after retirement | 11,873.0 and 11,916.9 |
| NFS CSI RWO | Original claim reused, exclusive client handoff and offline snapshot, restore and clone | 17,177.5 and 15,620.6 |
| NFS CSI RWOP | Same process and storage checks | 15,988.4 and 15,824.6 |
| NFS CSI RWX | Same checks with one writer enforced despite the access mode | 15,777.7 and 15,931.8 |

In the live local Redis trial the logical initial, second and final disk payloads were 135,500 / 1,375 / 3,000 bytes outbound and 341,125 / 2,000 / 3,250 bytes back. The copier admitted the known synthetic AOF format only. It tied each prefix to the prior client acknowledgement and verified the sealed file and offset again after quiescence. An arbitrary growing file or database tree cannot use this optimization.

The NFS tests used CSI driver v4.13.6 with a private Ganesha VFS 15.13 export on a dedicated 1 GiB loop filesystem on A's root disk. The server ran in an isolated Pod network namespace. The old client had to unmount, and the export had to stop before the new ACL could authorize the destination. The trial separately checked both worker mount tables. This was a controlled, trusted network. An ACL cannot fence unknown external writers.

Dynamic claims, snapshot contents, restored claims and clones were compared against the provider handles. In each access mode the original and both derived copies had separate handles, matching closed AOF trees and successful replay after the writer stopped. This contributed nine metadata checks. Replay adds no live writes. Snapshot-class [mount options](https://github.com/kubernetes-csi/csi-driver-nfs/blob/v4.13.6/docs/driver-parameters.md#volumesnapshotclass-parameters) explicitly selected NFS 4.1. No general CSI detach, EBS application volume or Ceph data path was tested on these instances. The earlier [attached-disk experiment](architecture.md#attachment-and-release) used a virtual test device.

### Established connection

One Redis connection survived two moves through a dedicated selectorless ClusterIP. An independent observer verified 4,669 probes, the same TCP flow, file descriptor and Redis client identity. Two writes submitted while traffic was blocked completed in 6,789.804 and 6,841.321 ms. The corresponding normal client holds were 7,746.9 and 7,863.9 ms. There was no reconnect on the measured flow.

This required a reserved lab /32, a managed EndpointSlice, an explicit routing change, a narrow NAT exception and a separately built adapter with a boot-bound permit. The standard build rejects the two-host permit. General Pod-IP continuity, ordinary established Service connections, meshed traffic and arbitrary CNI plugins remain unsupported.

### Refusals and recovery

Every accepted trial refused an unreserved restore, a whole evacuation with an exhausted disruption budget, and final clearance with a remaining VolumeAttachment. Twenty-one also refused a residual EndpointSlice. Six storage trials refused a residual CSI stage. One placement trial exercised six blocked destinations, including affinity, taint and topology conflicts.

The 68 deliberate rollbacks include 22 real PDB denials, 22 truncated transfers and 24 controllers killed while frozen. The total 144 controller interruptions also include 98 forward recoveries and 22 queue resumptions after a durable commit. In 49 cases a recovery had to identify an already restored container before publication. Each trial lost a receiver partway through a transfer. The original client process, coordinator disk, both workers and the control plane survived. These results give no assurance for worker failure, an expired fencing lease, storage partition, loss of all journals or a second active controller.

## Failed or excluded attempts

Six incomplete attempts preceded the accepted trials. They remain outside all counts and distributions above.

| Point of failure | Outcome and correction |
| --- | --- |
| Worker preflight | An invalid systemd version command stopped qualification. Both hosts now report `systemctl --version`. |
| Controller startup | `/run` was mounted noexec. The private transaction workspace now lives under `/var/lib/cmotion-pair`. |
| First Redis restore | After three intentional rollbacks, CRIU encountered a bundled BusyBox tar without `--no-unquote`. The transaction stopped with traffic held. The handler now requires GNU tar and checks helper resolution before freezing. |
| Private NFS start | Missing idmapper files in the service namespace blocked the export. The service now binds its private dependencies. |
| NFS provisioning | The first export inherited a read-only backing mount and left the claim Pending. The test uses its own ext4 filesystem within the disposable root volume. |
| Offline snapshot | Eight journal commits, three rollbacks and 23,253 writes preceded an I/O error. The **entire** run is excluded. After quiescence six read probes over NFS 4.2 failed on a 490,273-byte file. Six NFS 4.1 reads matched the local digest. The next trials pinned the version on server, client and snapshot operations. This isolates a failing combination, without proving a general defect in either implementation. |

The client-side verifier also rejected a later completed NFS run because it only recognized the older Docker export environment. The new verifier requires the two boot identities, systemd, direct CRI and the matching mount observations for this environment. Replaying the unchanged results succeeded. The trial is counted once.

## Reproduce or audit

The companion `cMotion-testing` checkout contains the full profiles and instructions in `tests/runtime/pair/README.md`. Use its matching feature branch. The reproducible public extracts are `docs/results/2026-12-30-ec2-native-trials.csv` and `docs/results/2026-12-30-ec2-native-moves.csv`. From the application checkout run the following read-only reconciliation.

```sh
python3 -B ../cMotion-testing/tests/runtime/aggregate.py --series ec2-native
python3 -B ../cMotion-testing/tests/runtime/aggregate.py --series runtime
```

The first command checks trial pairing, per-workload order, counts, recovery evidence, timings and transfer ratios. The second selects the local series. CSVs cannot re-prove process continuity on their own. The private verifier checks the owner ledger and per-move witnesses before export. Completed run results exclude checkpoint images, credentials and SSH keys from collection. Keep raw host and workload evidence private.

The EC2 pair was terminated and the final test resource inventory was empty. Repeat the trial only on authorized disposable infrastructure. The public plugin remains [read-only for these workloads](README.md#inspect-an-existing-workload).
