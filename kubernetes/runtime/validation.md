# Live Kubernetes PID 1 validation

The [31 December guest disk series](disk-stage.md) adds 120 moves in 12 completed trials, including 30 disk moves. The same report records two incomplete attempts, including a PostgreSQL integrity refusal. The guest series is included in the companion repository’s `runtime` aggregate. The historical measurements on this page predate that addition.

The [dedicated EC2 campaign](ec2.md) is a separate data set with 22 completed trials, 216 commits and 68 intentional rollbacks. It adds live tests of controller admission, topology rules, stored OCI observations, mount and snapshot metadata, three interrupted local volume handoffs and CRIU pre-dump chains.

The [follow-up local tests](local-native.md) cover the imported controller timing experiments and a live CSI capability comparison. Their counts are separate from the original local campaign below.

The separate [NativeMigration request runs](requests.md#local-request-validation) exercise the kubectl submission, durable decision and API reporting paths. Their nine trials include 72 committed moves, 29 deliberate rollbacks and 296,161 verified writes across four workloads per run.

## Local campaign

These are disposable local K3s experiments from 30 December 2026 UTC. A source Pod started with the standard runc handler. Only its replacement required the additional cMotion RuntimeClass. The destination kubelet created a fresh sandbox and a new container through CRI. The application itself was the restored PID 1. This is a limited proof of execution continuity under kubelet management.

Keep the [82 Docker and Compose commits](../validation.md) and [40 supervised ledger commits in 49 attempts](../native/validation.md) separate from these measurements. Those were different workloads, traffic paths, environments and hold definitions. This series used no EC2 instances.

The first 47 completed trials checked owner references and controller revisions. They predate [controller account verification](architecture.md#controller-identity). The later checks for authenticated creators and private reservation closure have offline tests. Only trials reporting `admissionMoves` can count the stronger evidence.

The [placement audit](placement.md) passed offline Go tests and a real kubectl v1.34.1 client against a synthetic HTTP API. The same HTTP run exercised Deployment, StatefulSet, EndpointSlice, disruption budget, CSI and simulated EBS records. No live cloud disk or live topology exercise is included in those results.

The [mount comparison](mounts.md) has offline parser, planner, decision journal and independent replay tests. The kubectl fixture supplied simulated Linux records, including duplicate publications and an orphan stage. None of the first 47 trials used the new two-read observer. Their driver-specific mount checks still apply. Count the additional checks only in results with `mountMoves` and `refusedMountClearances`.

The [interrupted rename exercise](architecture.md#interrupted-local-renames) separately ran the real Go decision and replica code on two private directories with a test controller. Five SIGKILL interruptions covered both sides of each rename and the released state. All five round trips preserved the appended test records. Both extra-directory injections stopped recovery and preserved the existing decision. The test used synthetic mount, runtime, application and Kubernetes records. Its ten directory handoffs are excluded from all live migration totals and latency measurements. The [subsequent EC2 trials](ec2.md#storage-and-integrity) exercised three of these interruption points on live claims.

The [snapshot audit](snapshots.md) passed unit tests and a real kubectl invocation against simulated snapshot, clone and restore objects. This included a gated StatefulSet replacement and a deliberate unrelated content reference that the client had to skip. Prior dynamic NFS trials verified bytes and application replay independently. They predate the new three-inventory audit. Only trials with `snapshotMetadataChecks` include those reads.

The [stored OCI audit](oci.md) passed a simulated containerd gRPC test and an end-to-end client test using real kubectl against a read-only API fixture. The first 47 trials used the live runtime adapter without this new comparison. Only results with `ociPreviews` include that additional check.

## Environment and scope

Both ARM64 workers ran K3s v1.34.1+k3s1, containerd 2.1.4-k3s2, runc 1.3.1, CRIU 4.3.1 and GNU tar 1.35. Worker A also hosted the API server. The Docker runs shared a 6.10.14 LinuxKit kernel in an 8 GiB VM. A successful `criu check` also emitted a veth creation error and a missing NSID warning under LinuxKit. The runner joined the new CNI sandbox and verified the network namespace in the restored task. No test attempts to restore the original Pod IP.

Each round moved four processes from worker A to B individually, then evacuated B back to A. `solo` was a standalone Redis, `memory` a standalone Memcached, `web` a Redis Deployment and `store` a Redis StatefulSet. The first series used one replica per controller. The paired trials used two. Every trial used the same stock application images. The first Memcached Pod used a tag. Restores required the resolved image digest. The local PV pair backed `solo`. In CSI trials, only `store` used a PVC. Movement totals therefore include storage-free moves in the storage trials.

The sub-second objective remains open. The driver holds an in-flight request at a lab relay, serially checks Kubernetes and runtime observations and waits for endpoint convergence. Managed workloads additionally wait for real eviction and controller-created replacements. The tests intentionally retain all of these delays. They make no availability guarantees for arbitrary clients or workloads.

Across the first ten completed trials, **104 moves committed, 30 intentionally rolled back, and 13 return evacuations completed**. The four moving workloads acknowledged 237,191 verified writes. The stationary siblings in the paired trials acknowledged an additional 23,241. There were zero detected integrity failures. Median total and final hold were 10,486.85 and 6,201.4 ms. None was below one second. Results span successive development builds. They exclude the interrupted experiments described below. The companion checkout contains the sanitized `docs/results/2026-12-30-runtime-{trials,moves}.csv` files.

## Docker worker series

Six completed development trials produced **64 commits, 18 intentional rollbacks and 158,082 verified writes** across eight successful return evacuations. No integrity failures were detected in those trials. The median total migration took 10,939.85 ms and the median final hold took 6,971.8 ms. The longest total was 24,867.2 ms. No commit achieved a hold below one second. These runs predate the evacuation queue journal. The retirement and transfer checks were tightened during this series.

| Trial | Commits | Writes | Median total | Median hold | Max hold | Max client gap | Max latency | Evacuation durations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Memory only | 8 | 17,468 | 10,269.15 | 5,877 | 8,340.5 | 8,352.299 | 8,332.201 | 45,798.1 |
| Local PV | 16 | 33,654 | 11,050.8 | 7,103.35 | 12,023.1 | 12,031.251 | 12,010.855 | 60,959.4 and 47,919.8 |
| Static NFS RWO | 8 | 22,854 | 10,602.7 | 5,290.75 | 12,055.9 | 12,063.996 | 12,042.198 | 51,314.2 |
| Static NFS RWOP | 8 | 25,252 | 11,967.8 | 6,847 | 16,827.9 | 16,813.255 | 16,792.927 | 65,979.5 |
| Static NFS RWX | 16 | 38,444 | 11,110 | 7,516.1 | 14,480.4 | 14,498.506 | 14,478.011 | 71,394.9 and 49,837.6 |
| Dynamic NFS RWO | 8 | 20,410 | 11,376.4 | 6,440.55 | 12,698.9 | 12,699.618 | 12,678.242 | 54,015.6 |

Each run denied one unreserved application start and refused one evacuation with an exhausted budget before moving any Pod. The three deliberate rollbacks per run were a real eviction denial after preflight, a truncated final transfer and controller death with the source frozen. The driver killed 22 controllers and six receiving agents in total. Six controller interruptions are already counted among rollbacks. The other 16 recovered forward in a median 5,354.15 ms, ranging from 1,970.7 to 8,758.5 ms. The median rollback took 1,003.75 ms, ranging from 943 to 4,191.6 ms. There were eight retries before sending application bytes.

Of the 64 commits, four included an incremental local PV copy and ten reused a CSI volume. The dynamic run then retired its writer. Snapshot readiness took 558.6 ms. Provisioning and inspecting the restored PVC took 3,378.5 ms and the direct clone took 2,864.8 ms. The full offline exercise took 13,570.5 ms. The original and both copies had distinct handles and identical closed files. All three replayed 4,440 writes to the expected checksum. Those writes are already included in the dynamic trial.

| Committed transfer bytes | Initial | Second | Frozen final | Sum |
| --- | ---: | ---: | ---: | ---: |
| Logical checkpoint | 331,502,162 | 115,308,863 | 164,944,640 | 611,755,665 |
| Encoded checkpoint | 46,367,668 | 15,265,063 | 22,355,851 | 83,988,582 |
| Local disk | 1,823,625 | 7,875 | 20,500 | 1,852,000 |
| Encoded local disk | 2,433,880 | 15,036 | 31,848 | 2,480,764 |

The median final checkpoint payload was 42.08% of the initial payload. The range was 23.45% to 94.37%. The longest client latency at a live pre-copy pause was 883.301 ms. Two-worker baseline CPU varied from 0.2776 to 0.4373 cores. During commits the median was 0.48425 cores and the peak interval average was 0.7526. The median memory delta was +45,957,120 bytes, ranging from −14,774,272 to +98,705,408 bytes.

## Independent kernels and two-replica trials

Three runs used separate Linux 6.12.117+deb13-cloud-arm64 kernels in QEMU 10.2 guests on one ARM64 host. Each guest had two vCPUs, 2,304 MiB RAM, a private ext4 root and a distinct verified boot ID. The first used a previously built copy of the guest filesystem. The wrapper rebuilt the guest files for the other two. CRIU's general check returned success with a missing tun device warning. These trials used the same full-dump and block transfer algorithm. The VM results qualify separate kernels with matching CPUs and runtime versions on one physical host.

| Trial | Commits | Moving writes | Median total | Median hold | Max hold | Max client gap | Max latency | Evacuation durations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| VM memory | 8 | 13,837 | 7,723.85 | 4,624.2 | 5,922.6 | 5,936.428 | 5,915.482 | 35,035.1 |
| VM local | 16 | 26,087 | 8,830.4 | 5,838.95 | 8,951.4 | 8,957.544 | 8,932.886 | 38,719.2 and 40,331.2 |
| Docker paired | 8 | 22,988 | 12,062.35 | 7,790.8 | 13,437.6 | 13,452.347 | 13,430.96 | 47,794.7 |
| VM paired with local | 8 | 16,197 | 9,210 | 6,223.35 | 7,775.9 | 7,780.504 | 7,760.32 | 41,786.4 |

The three VM runs accounted for 32 commits, including six local volume moves, nine deliberate rollbacks, 11 controller deaths and three receiver deaths. Median rollback was 705.4 ms. Median forward recovery within a move was 4,016.45 ms across six interruptions. Two further recoveries were between evacuation moves. Recovery from a committed local move verified the new owner and selected the next Pod in 978.7 and 958.5 ms. The Docker paired run took 1,060.7 ms at that boundary. Those intervals start at recovery entry and end when the next cordoned inventory and queue position agree. The first VM memory run predated this queue test.

Across VM commits, the checkpoints sent 125,630,466 initial, 24,185,543 second and 45,399,585 final logical bytes. The encoded total was 26,773,880 bytes. The median final-to-initial ratio was 26.07%. Local disk transfers sent 1,860,875 initial, 8,000 second and 22,500 final bytes, or 2,538,976 bytes encoded. The largest pre-copy latency was 572.623 ms. Baseline CPU ranged from 0.1325 to 0.2049 cores. The median commit used 0.5491 cores and the peak interval average was 1.2049. Median memory change was +53,327,872 bytes, ranging from −22,794,240 to +130,519,040. All three runs had zero client dial retries.

The two [paired trials](architecture.md#selecting-one-of-two-replicas) moved one replica per controller with independently routed writes to a live sibling. The Docker siblings verified 13,367 writes, with a maximum gap of 226.005 ms and a maximum latency of 102.868 ms. The VM siblings verified 9,874 writes, with a maximum gap of 59.438 ms and a maximum latency of 29.449 ms. Neither pair required a dial retry. The sibling measurements describe only their own traffic. They cannot substitute for measured interruptions to the migrating processes.

## Follow-up CSI trials

Three fresh clusters added **24 commits, nine intentional rollbacks and 69,411 verified writes**. This includes 18 memory-only moves, two NFS StatefulSet moves and four StatefulSet moves that detached and reattached a virtual disk. The three evacuations completed. Each cluster refused one unreserved start and one preflight with an exhausted budget. Across the three runs there were 15 controller and three receiver interruptions, zero dial retries and zero detected integrity failures. The per-move and trial files are `docs/results/2026-12-30-runtime-csi-{moves,trials}.csv` in the testing checkout.

| Trial | Writes | Median total | Median hold | Max client gap | Max latency | Evacuation | Between-move recovery |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Docker dynamic NFS RWO | 24,724 | 12,534.7 | 7,379.55 | 16,265.695 | 16,244.282 | 62,760.6 | 1,371.8 |
| VM attached RWO | 22,123 | 8,519.45 | 4,778.5 | 24,778.069 | 24,757.91 | 58,449.2 | 1,112.4 |
| VM attached RWOP | 22,564 | 8,942.65 | 5,135 | 26,366.446 | 26,346.3 | 68,594.9 | 1,076.6 |

The [attached disk](architecture.md#attachment-and-release) was a 128 MiB ext4 filesystem on one exclusive virtual SCSI device. The source of each outward move started as an ordinary Redis process with an open append-only file on a prebound PVC. The replica retained its ordinal, Service, PVC, PV, filesystem, run ID, file descriptor and offset while changing Pod UID, worker and attachment UID. A controller was killed at the detached boundary on both outward moves. Before granting ownership, recovery had to see no device on either worker, no mount, no Kubernetes attachment, an unchanged binding and a single unscheduled claimant.

| Disk move | Total | Hold | Release | Grant to verified mount | Forward recovery |
| --- | ---: | ---: | ---: | ---: | ---: |
| RWO A to B | 23,052.9 | 20,522 | 3,916 | 11,592.6 | 15,522 |
| RWO B to A | 27,464.5 | 24,767.1 | 11,509.2 | 8,621.7 | — |
| RWOP A to B | 28,351.5 | 25,563.3 | 9,532.3 | 10,802.1 | 14,889.8 |
| RWOP B to A | 32,289.7 | 26,366.7 | 13,176.2 | 8,203.3 | — |

Release starts on accepted eviction. Grant to verified mount includes Kubernetes scheduling, CSI publication and sandbox creation. Forward recovery overlaps these intervals. The RWO outward move preserved descriptor 9 at byte 246,148. A separate provider check refused simultaneous attachment, release of a mounted device and stale permission reuse. No disk image was copied as part of attachment. The NFS run also replayed 5,194 writes from each of the three closed trees in an offline snapshot and clone exercise lasting 14,017.7 ms.

Across these 24 commits, the three passes sent 103,309,711, 26,688,819 and 45,547,377 logical checkpoint bytes, or 24,229,198 encoded bytes. Median final-to-initial ratio was 29.35%. Median worker load was 0.53175 cores and median RAM change was +38,529,024 bytes. The maximum pre-copy latency was 421.61 ms. Median forward recovery within a move was 4,944 ms and median rollback took 783.3 ms. None of the 24 holds met the one-second objective.

## Established TCP trials

Two fresh VM clusters completed **32 commits, six planned rollbacks, four evacuations and 58,953 verified writes**. Each cluster refused one missing restore reservation and one evacuation with an exhausted disruption budget. The trials included eight controller kills, two receiver kills, zero dial retries and zero detected integrity failures. See the companion `docs/results/2026-12-30-runtime-tcp-{moves,trials}.csv` files and the [network arrangement](architecture.md#preserving-one-redis-connection).

| Trial | Moving writes | Additional socket checks | Median total | Median hold | Max client gap | Max latency |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Guest A to secondary address | 26,492 | 6,789 | 8,675.1 | 4,960.1 | 8,790.123 | 8,769.941 |
| Observer Pod to dedicated ClusterIP | 32,461 | 7,499 | 8,909.25 | 6,518.25 | 15,739.703 | 15,719.323 |

Each row covers all four moving workloads. Only the four `solo` moves in each trial preserved the additional socket. Each client dialed once. Both retained the same server file descriptor, addresses, ports, Redis client ID and random client name across two round trips and an interruption at the commit decision. The direct-address client paused its probes at the handoff. Its four Redis holds ranged from 4,289.8 to 4,903.8 ms.

In the dedicated Service trial, the observer sent a real write on the open connection while both kernels blocked delivery. It then verified one increment, the matching checksum and the original socket identity. Those four writes are included only once in the moving write count. Their measured submission-to-receipt times were 13,377.551, 13,340.03, 6,730.859 and 6,751.049 ms. The four corresponding holds were 15,762.4, 15,705.5, 7,776.4 and 7,880.3 ms. Retransmission backoff and the controller's own work both contribute. The results establish continuity for one prearranged flow and miss the latency objective.

Across these 32 commits the logical checkpoint passes sent 126,942,379, 25,631,046 and 40,463,409 bytes. Encoded frames totaled 25,976,198 bytes. The median final-to-initial ratio was 25.175%. The largest pre-copy latency was 597.612 ms. The median worker load was 0.524 cores and median RAM change was +50,018,304 bytes. Median forward recovery within a move was 4,797.45 ms and median rollback took 675.55 ms.

## Two-container Pod trials

Two additional K3s VM pairs tested [two running containers](architecture.md#two-running-containers-in-one-pod). Each cluster ran the full four-workload suite. Only the Memcached Pod contained two servers. In one run both were regular containers. In the other Memcached ran as a native sidecar alongside a regular Redis. Each move required two different PID 1 tasks in one new sandbox, separate sealed checkpoints, both original execution identities, exactly one increment per client and one final Pod owner.

| Layout | Pod commits | Two-container commits | Original client writes | Second client writes | Median total | Median hold | Max client gap | Max latency |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Two regular containers | 16 | 4 | 28,830 | 7,374 | 8,709.1 | 5,083.75 | 8,583.676 | 8,563.475 |
| Restartable init and regular | 8 | 2 | 20,865 | 5,189 | 10,512.4 | 5,854 | 10,765.72 | 10,745.498 |

The six two-container moves had a median total of 11,116.35 ms and a median hold of 4,870.7 ms. The sidecar holds were 6,767.9 and 5,705.6 ms. Group commit recovery took 2,215.5 ms in the regular test and 2,191.7 ms in the sidecar test. Each trial also killed the coordinator with both processes frozen and rolled back both clients. Across the two runs there were 24 commits, eight planned rollbacks, three evacuations, 12 controller kills, two receiver kills, no dial retries and zero detected integrity failures. Each trial refused a missing ticket and a whole evacuation blocked by a disruption budget.

Across all 24 commits, logical image transfers were 119,574,656, 23,811,210 and 38,626,303 bytes. The encoded total was 24,841,912 bytes. Median final-to-initial ratio was 25.83%. Median worker usage was 0.5693 cores and median RAM change was +55,111,680 bytes. The maximum pre-copy latency was 505.918 ms. Median forward recovery was 2,203.6 ms and rollback was 805.6 ms. The companion `docs/results/2026-12-30-runtime-group-{moves,trials}.csv` files aggregate bytes for both tasks on each affected Pod. The extra Redis stream contributes 12,563 writes separately from the 49,695 original client writes. Neither the second process nor a rollback is an additional Pod commit.

## Evacuation storage checks

Three additional clusters ran the [source attachment audit](architecture.md#checking-storage-before-clearing-a-worker) on every evacuation scan. Every cluster rejected an exhausted budget before moving a Pod. After all four Pod moves each also rejected a test VolumeAttachment on an otherwise empty worker. Its driver and PV did not exist. The runner removed only that fixture by UID, then proved clearance with a fresh read. The negative exercise is included in elapsed evacuation time.

| Backend | Commits | Rollbacks | Verified writes | Median hold (ms) | Evacuation (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Independent guests with an attached RWO disk | 8 | 3 | 23,684 | 4,536.35 | 66,902.4 |
| Dynamic NFS CSI on Docker workers | 8 | 3 | 19,401 | 6,077.2 | 53,385.3 |
| Independent guests with an attached RWOP disk | 8 | 3 | 22,715 | 4,796 | 57,609.5 |

Only the StatefulSet used the disk or share. Across all 24 commits median duration was 9,950 ms and median hold was 5,076.75 ms. The four attached-disk moves held for 19,133.6 to 29,806.9 ms. The worst client gap was 29,806.662 ms and maximum latency was 29,786.473 ms. One connection attempt retried before any write. Fifteen controller and three receiver kills produced no detected integrity failures. The NFS offline check verified three AOF sets and replayed 4,295 writes. See the companion repository's `docs/results/2026-12-30-runtime-audit-{trials,moves}.csv` for individual measurements.

## Workloads with readiness probes and placement rules

Two [policy trials](architecture.md#preserving-readiness-and-placement) used the same four moving workloads, including normal Service and UID checks. The Docker run added eight commits and 21,927 verified writes with a median hold of 7,461.55 ms. The guest run used two replicas per controller and the local PV pair. It added eight commits and 19,967 verified writes with a median hold of 8,683.5 ms. The two stationary siblings verified 12,714 additional writes. Their largest write gap was 76.662 ms.

Across both runs median duration was 11,701.05 ms. Maximum client latency was 12,665.202 ms. No dial retries or integrity failures occurred. Each trial included three rollbacks, one refusal for insufficient node rank, one for an untolerated taint, one for an exhausted disruption budget and one for a remaining attachment. The kubelet readiness probe required two successful TCP checks. The median interval from starting restore to gated ContainersReady was 1,982.55 ms. The companion repository includes `docs/results/2026-12-30-runtime-policy-{trials,moves}.csv`.

The initial Docker attempt failed on the second leave-running dump with an in-flight listener connection. The new probe guard drains the queue without asking CRIU to ignore connections. The first paired VM attempt refused preflight because the harness omitted the readiness check for the stationary sibling. Both replicas now require the same policy checks. Neither attempt contributed a commit.

## Child processes in the restored container

The [process tree trials](architecture.md#multiple-processes-in-one-container) launched the three Redis workloads from a waiting shell. Kubelet tracked the shell as PID 1. The Redis child had its own namespace PID and memory witness. Each trial committed six two-process handoffs plus two single-process Memcached handoffs and exercised three rollbacks. Both verified the child shutdown, shell exit status and kubelet termination record.

The Docker run verified 17,856 writes and a median hold of 5,333.65 ms. The independent guest run verified 23,808 writes and a median hold of 5,801.95 ms. Its StatefulSet used the attached RWO disk. The open AOF descriptor and offset belonged to the Redis child. Holds on those two moves were 28,794.2 and 24,923.4 ms. Across all 16 commits the median duration was 10,385.35 ms, maximum request latency was 28,787.293 ms and maximum gap was 28,807.478 ms. Nine controller kills and two receiver kills produced no detected integrity failures or dial retries. See the companion repository's `docs/results/2026-12-30-runtime-tree-{trials,moves}.csv`.

## PostgreSQL on an attached volume

Two independent guest clusters exercised [a seven-process PostgreSQL StatefulSet](architecture.md#postgresql-session-on-a-statefulset). ReadWriteOnce completed a round trip with 2,901 SQL writes. ReadWriteOncePod completed two round trips with 5,071. All six database handoffs retained the original advisory lock, backend PID, random session setting, postmaster identity, file descriptor and position. The source and destination PGDATA file hashes matched before restore. The index, heap, sequence, entire write chain and ordered row digests verified. The first database handoff in each cluster recovered from a controller kill with both workers detached.

Across the six database moves the median total was 27,606.55 ms and the median hold was 24,345.75 ms. The release and reattachment intervals together accounted for a median 76.8% of the individual holds. Release ranged from 6,223.8 to 12,388.7 ms and reattachment from 9,083.4 to 10,888.7 ms. The three median logical checkpoint payloads were 9,245,619, 1,405,368 and 1,657,271 bytes. Disk data stayed on one medium. The longest client gap was 27,968.975 ms and the longest request took 27,948.259 ms.

Including the other three workloads, the runs committed 24 moves, completed six deliberate rollbacks and verified 59,918 writes including the 7,972 SQL writes. Ten controller kills and two receiver kills produced no detected integrity failures or connection retries. See `docs/results/2026-12-30-runtime-pg-{trials,moves}.csv` in the companion checkout. Initial diagnostic runs attempted SQL before initialization completed, omitted the explicit CSI fixture type and then encountered an extra image-declared volume. The runner now waits for the session, checks the storage type and mounts the exact claim at the declared data path. Neither failed diagnostics nor a separate two-move smoke test count towards these totals.

## Controller loss with the destination already running

In a separate RWO trial the controller was killed after kubelet reported ContainersReady and before cMotion could record the verified result. The replacement's readiness gate remained closed. Three transactions recovered by inspecting the existing container on worker A. From recovery entry to the next confirmed write took 2,116.7 ms for standalone Memcached, 1,774.2 ms for the Redis Deployment and 2,629.9 ms for the PostgreSQL StatefulSet. These figures exclude all work before the crash. The corresponding full holds were 3,818.3, 5,880.8 and 21,218.6 ms.

The trial completed eight commits and three deliberate rollbacks with 18,903 verified writes, including 2,923 SQL inserts. Eight controller kills and one receiver kill produced no detected integrity failures. See `docs/results/2026-12-30-runtime-restored-{trials,moves}.csv`. To repeat, add `RESTORE_CRASH=1` to the guest PostgreSQL command. Only single-container trials with no `DIRECT` connection support this recovery test.

## Kubelet event stream comparison

Two fresh VM pairs ran two memory-only round trips each. The optional [EventedPLEG](https://kubernetes.io/docs/tasks/administer-cluster/switch-to-evented-pleg/) fixture enabled the feature only on the disposable guests. This feature was [alpha and disabled by default on the tested version](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/features/kube_features.go). The [kubelet relist interval](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/kubelet.go) also changes when events are enabled.

| Guest configuration | Commits | Writes | Median duration | Median hold | Median restore to gated ContainersReady |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default polling | 16 | 27,319 | 8,630.4 ms | 5,071.5 ms | 687.35 ms |
| EventedPLEG enabled | 16 | 44,131 | 14,932.5 ms | 10,570.75 ms | 3,662.2 ms |

Both event-enabled workers had exactly one successful stream, zero connection errors, zero discarded events and an unchanged kubelet process start time. The [event counters](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/pleg/evented.go) increased by 147 across both workers, including background activity. Neither trial found an integrity error. The different run lengths account for some of the difference in write totals. These were separate development builds with variable host load. No performance guarantee or general causal inference follows from the comparison. The default remains unchanged. See `docs/results/2026-12-30-runtime-pleg-{trials,moves}.csv`.

## Mixed resource classes

Both trials ran Guaranteed standalone Redis and StatefulSet Pods alongside BestEffort Memcached and Deployment Pods. The verifier compared the API class, OCI cgroup and live process cgroup on each worker. Other trials use Burstable Pods.

| Workers and storage | Commits | Verified writes | Median hold | Longest request | Return evacuation |
| --- | ---: | ---: | ---: | ---: | ---: |
| Docker, local PV, three recoveries after container start | 8 | 23,183 | 7,156.55 ms | 14,877.065 ms | 68,830.4 ms |
| Independent kernels, parent and child processes, RWO attachment | 8 | 26,156 | 6,331.9 ms | 29,464.128 ms | 89,486.2 ms |

Each run first refused an evacuation with an exhausted disruption budget, completed three deliberate rollbacks and refused one unreserved container start. Twelve controller kills and two receiver kills across both trials produced no detected integrity failures or dial retries. The different workloads and storage configurations preclude isolating the cost of each resource class. See `docs/results/2026-12-30-runtime-qos-{trials,moves}.csv` in the companion checkout.

## PostgreSQL on separate local volumes

Two independent VM pairs moved a seven-process PostgreSQL Pod between [two retained local claims](architecture.md#replicating-a-postgresql-data-directory). Both trials recovered once after source revocation, with no volume active. Each preserved the SQL session and ran an offline page checksum scan on the final restored worker after a clean database shutdown. The data directory had 1,013 entries and ranged from 33,316,634 to 33,759,002 logical bytes across captures.

| Pre-copy implementation | Database moves | SQL writes | Median database hold | Longest pre-copy request | Final distinct disk bytes per move |
| --- | ---: | ---: | ---: | ---: | ---: |
| Transfer while held | 2 | 3,008 | 23,952.25 ms | 8,265.498 ms | 188,416–303,104 |
| Stage on source, then transfer after resuming writes | 4 | 5,997 | 13,313.05 ms | 1,289.164 ms | 180,224–303,104 |

The second build also synced reconstructed files in bounded parallel batches. Live copies only provide reusable blocks. The final frozen pass still reads and reconstructs the full tree. The longest database holds included a deliberate coordinator crash. The sample sizes, variable host load and number of injected failures per move differ. Neither build met the one-second target. See `docs/results/2026-12-30-runtime-pg-local-{trials,moves}.csv` in the companion checkout for individual transfer sizes and timings.

Including the three other workloads, these two trials completed 24 commits and six deliberate rollbacks, with 58,873 verified writes including the 9,005 inserts. There were no dial retries or detected integrity failures. A separate staged trial stopped after five commits during inspection of an already committed owner. An external SQL write created a transient backend while the runtime checked cgroup membership. The controller now drains the client during this inspection, checks the exact runtime and database session, and verifies the next acknowledgement. That partial trial is excluded from all totals.

## Both members of each controller

The two six-Pod trials used a separate traffic stream for each standalone workload, both Deployment members and both StatefulSet ordinals. Each controller also had a pooled Service. It had to retain the other member as its sole ready endpoint while its selected replacement was gated. The journal and verifier checked independent per-replica identities, write progress, revision and budget. Neither controller used a volume in these two trials.

| Workers | Commits | Verified writes | Median hold | Longest request | Return evacuation |
| --- | ---: | ---: | ---: | ---: | ---: |
| Docker, memory only | 12 | 48,446 | 7,455.95 ms | 12,121.125 ms | 89,991.7 ms |
| Independent kernels, placement rules, local standalone PV | 12 | 44,727 | 8,074 ms | 15,591.414 ms | 85,225 ms |

The first trial had two dial retries before any write bytes were sent. The second had none. Each first refused an evacuation with an exhausted disruption budget. A remaining VolumeAttachment after all six Pods moved also prevented clearance. Two further attempts in the guest run stopped on a hard affinity mismatch and an untolerated taint. The guest run also killed the coordinator five times after container start and before commit. From recovery entry to the next acknowledgement took 2,379.9–4,273.9 ms.

The two runs completed six deliberate rollbacks with 13 controller kills and two interrupted receivers. There were no detected integrity failures. See `docs/results/2026-12-30-runtime-replicas-{trials,moves}.csv` in the companion checkout. The Deployment routes required labels assigned before test writes began. No application session was redistributed across replicas.

## Non-attaching CSI exports

Three additional Docker trials verified [exclusive publication of NFS CSI exports](architecture.md#non-attaching-csi-exports). In the two six-Pod trials each ordinal had a separate static PV, server and backing volume. The coordinator was killed after the selected server stopped on each outbound storage move. On return, the static RWX run also interrupted the coordinator after five destination starts.

| Configuration | Commits | CSI handoffs | Verified writes | Median hold | Longest request | Return evacuation |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Two static RWOP claims | 12 | 4 | 56,964 | 9,853.55 ms | 21,294.228 ms | 86,241.1 ms |
| Dynamic RWX claim | 8 | 2 | 23,171 | 7,743.7 ms | 13,337.052 ms | 76,588.7 ms |
| Two static RWX claims with restore interruptions | 12 | 4 | 64,973 | 9,258.25 ms | 28,453.158 ms | 132,994 ms |

The ten moves with a volume held the application for 11,676.2–28,474 ms, median 13,668.75 ms. For this non-attaching driver, `detachMs` measures eviction to verified shutdown and `attachMs` measures granting access through the observed target mount. Their medians were 4,098.85 and 2,611.05 ms respectively. No blocks were copied by cMotion. NFS network traffic is outside the frame totals. The dynamic run checked three distinct volumes after retiring the writer, including snapshot recovery and a clone. All three AOFs matched and the replay verified 4,862 writes.

The completed runs totaled 32 commits, nine intentional rollbacks, 22 controller kills, three interrupted receivers and 145,108 verified writes. None needed a dial retry or detected an integrity failure. Each evacuation refused to clear an empty worker with a residual attachment. See `docs/results/2026-12-30-runtime-exports-{trials,moves}.csv` in the companion checkout.

An earlier attempt stopped after four memory moves and before the first ordinal move. The Docker worker's kubelet parent and nested Pod bind shared a propagation group and exposed two mount records per ordinal. The worker setup now creates a separate group and checks the exact initial inventory before the first migration. The verifier still refuses duplicates. The failed attempt is excluded from the totals.

## Where the application waits

With `LOCAL_API=1 ROUNDS=2` and default PLEG polling, a fresh guest pair completed 16 memory moves, three intentional rollbacks and two return evacuations with 24,376 verified writes, no dial retries and no detected integrity failures. Median duration was 7,087.05 ms. Median application hold was 4,841.7 ms, compared with 5,071.5 ms in the [earlier polling run](#kubelet-event-stream-comparison). The shortest hold was 2,020.6 ms. The longest request took 7,180.884 ms. These independent trials had different host loads. The experiment combines transport reuse, fewer exec calls and shorter polling, so it cannot attribute a difference to any one change.

The driver appended monotonic offsets to the journal at each boundary. The table gives independent interval medians in milliseconds. The medians need not add up to the median total. The first and last columns of measurements include the actual traffic hold and resumed acknowledgement.

| Eight moves each | Hold to freeze request | Pause and check | Final capture and transfer | Frozen to restore permit | Permit to readiness observation | Verify to commit | Commit to publishing | Publish and wait for Ready | Remaining checks and acknowledgement | Entire hold |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standalone | 124.7 | 49.8 | 234.6 | 33.55 | 505.95 | 257.65 | 20.3 | 730.05 | 457.1 | 2,358.85 |
| Controller-managed | 122.9 | 53.25 | 264 | 2,713.05 | 906.4 | 299.25 | 21.75 | 695.55 | 84.9 | 5,208.2 |

Standalone candidates already had a sandbox before the hold. Controller moves had to evict the source, observe retirement, admit the replacement and wait for its sandbox. Publication includes a selector change on standalone moves, a status patch and a wait for kubelet's Ready condition. The last interval includes EndpointSlice convergence and a route probe. See `docs/results/2026-12-30-runtime-api-{trials,moves}.csv`.

An earlier trial stopped after 11 commits on an empty [placeholder EndpointSlice](https://github.com/kubernetes/endpointslice/blob/v0.34.1/reconciler.go). A null endpoint list represents no entries. A [null ready condition](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/api/discovery/v1/types.go) on an existing endpoint counts as ready. The verifier now handles both, checks the UID and IP for premature publication, and still requires a unique matching destination. Only the complete rerun contributed results.

## Immutable ConfigMap and PVC trials

Two new clusters ran Redis with [configuration supplied as mounted files](architecture.md#immutable-configuration-files). Each cluster moved a standalone Redis, a Deployment member, a StatefulSet ordinal and an unmodified Memcached control to the second worker and back. Each Redis workload read a distinct keepalive value at startup. Twelve of the 16 moves checked the loaded setting, API identity and actual mounted contents before and after restore.

| Workers and storage | Commits | Verified writes | Median duration | Median hold | Maximum hold | Longest request |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Docker, separate local claims for the standalone Pod | 8 | 19,515 | 11,677.25 ms | 8,456.35 ms | 10,295.4 ms | 10,288.745 ms |
| Independent kernels, attached RWOP disk for the StatefulSet | 8 | 19,264 | 7,962.8 ms | 4,717.55 ms | 24,601.2 ms | 24,581.061 ms |

The runs verified 38,779 writes, six rollbacks, 15 controller interruptions and two interrupted checkpoint receivers. Both used `LOCAL_API=1 RESTORE_CRASH=1`. Each return evacuation inspected three destinations that had already started when the controller was killed. Neither trial required a dial retry or detected an integrity failure. The local copy and disk handoff protocols remained separate from the configuration checks. See `docs/results/2026-12-30-runtime-config-{trials,moves}.csv`.

## Dedicated Service selector trial

A fresh guest pair ran two memory-only round trips with [Service isolation](architecture.md#using-a-dedicated-service-to-isolate-a-replacement). The run completed 16 moves including eight isolated standalone moves. It verified 22,791 writes with three intentional rollbacks, four controller deaths, one interrupted receiver, no dial retries and no detected integrity failures. Median hold across all workloads was 3,734.55 ms. The longest request took 8,750.891 ms.

The eight standalone moves held traffic for 1,190.5–2,643 ms, median 2,078.95 ms. The interval from recording publication to completing both selector and label edits had a median of 48.35 ms. The remaining route checks through acknowledgement took another 478.95 ms at the median. In this trial kubelet readiness was checked before commit, while all Service selectors excluded the candidate. The other eight moves still required a readiness gate and had a median hold of 5,665.4 ms. See `docs/results/2026-12-30-runtime-selection-{trials,moves}.csv`.

## Single-use release trials

Two fresh guest pairs used [concurrent runtime verification](architecture.md#single-use-release-and-concurrent-verification). The two-round trial verified 23,515 writes across 16 commits with a median hold of 3,393.25 ms. For the eight isolated standalone moves the median was 1,354.35 ms and the range was 1,001.5–2,020.8 ms. The other eight moves had a median hold of 5,731.4 ms. The maximum request latency was 7,232.038 ms. None met the one-second target.

From the restore decision, the eight isolated moves took a median 518.5 ms to obtain the runtime and application witnesses and 368.15 ms to observe Ready. These intervals overlap. The read-only Service probe took a median 56.575 ms with 13 attempts across eight cutovers. Both probes and release sequencing changed, and the host load varied between runs.

The separate recovery run verified 13,294 writes and eight commits, with a median hold of 3,905.6 ms. It inspected three running replacements after controller loss in Restoring, including the isolated Memcached replacement. A recovered task has no early witness timing. Across both trials there were six deliberate rollbacks, 11 controller interruptions, two interrupted receivers, no application dial retries and no detected integrity failures. See `docs/results/2026-12-30-runtime-release-{trials,moves}.csv`.

## Direct CRI trials

Three trials checked 79 [CRI observations](architecture.md#read-only-cri-v1-observations) against runtime and ownership evidence. They committed 32 moves and deliberately rolled back ten transactions, with 17 controller interruptions, three receiver interruptions, no application dial retries and no detected integrity failures. The first attempt to launch the new client was missing its initramfs entry. It failed before the first transfer and is excluded. The runner now includes the client when requested.

| Trial | Commits | Primary writes | Additional sidecar writes | CRI observations | Median hold (ms) | Maximum request latency (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Guest memory, two rounds | 16 | 24,268 | 0 | 35 | 5,033.7 | 8,036.631 |
| Docker, native sidecar | 8 | 28,320 | 7,185 | 25 | 7,989.9 | 21,840.413 |
| Guest memory, interruption after restore | 8 | 14,788 | 0 | 19 | 3,675.85 | 7,096.377 |

The two-round trial had a 1,696.25 ms median hold for the eight isolated standalone Pods. The longest of these holds was 6,957.3 ms. The source witness alone took 4,102.9 ms in that move. Host memory pressure was high. These results do not establish a speedup. The recovery trial verified three already-started destinations after controller loss. It also made 11 independent source comparisons in the plugin, matched the guest's ordinary CoreDNS Pod, blocked a simulated one-second discrepancy and refused a foreign UID on the worker. The full observations remain private. See `docs/results/2026-12-30-runtime-cri-{trials,moves}.csv`.

## Systemd and compact guest startup

The systemd lab started two ARM64 workers with separate Linux boots, systemd as PID 1 and a delegated K3s service. The normal and restore handlers both reported the systemd driver. Both Nodes became Ready, CoreDNS rolled out and its real CRI receipt matched the API. The wrong-UID and stale-receipt checks refused the simulated mismatches. The 896 MiB guests used a private compressed base with separate writable overlays. The workstation free-space cutoff then stopped this run **before a migration**. Two earlier guest pairs had also reached the disk cutoff. These observations qualify startup only.

Early image preparation could not fit the initial archive in a smaller guest. The preparer now uses 1,152 MiB and verifies a clean unmount. The first compact boot lacked a usable `/init` for the root transition. A regular init executable fixed the failure. None of the boot diagnostics or interrupted trials enter the migration statistics.

## What counted as a commit

- Kubernetes and containerd identified a new Pod UID, sandbox, container ID, cgroup and shim on the requested worker. The image digest stayed constant. The shim owned the restored process. Its security settings, sandbox namespaces, hostname and stats were checked. A final controlled shutdown had to produce a clean kubelet exit event and logs for Redis.
- Redis retained its in-memory run ID, and Memcached retained a random nonce written only at initialization. Counters and rolling checksums matched every acknowledgement. The report generator independently reconstructed the checksum history, checked the ownership ledger and verified the worker and Pod UIDs throughout evacuation.
- A scheduled candidate could report ContainersReady while its custom readiness gate excluded it from serving. Publication needed a durable decision, verified process continuity, a unique ready EndpointSlice and a successful read-only identity probe through the original ClusterIP. Both the old task and the old Pod UID had to be retired.
- Storage moves checked the open descriptor, exact position, file sizes and hashes of the Redis AOF segments and manifest, and ran `redis-check-aof`. The NFS CSI driver was v4.13.6. The dedicated server allowed one worker IP at a time even for ReadWriteMany. The local experiment transferred only appended bytes between distinct, retained, worker-bound claims.
- Each client held a persistent TCP connection to the loopback relay. The relay used a fresh Service connection for each write except for the four established-socket writes above. Failed connects could be retried only before application bytes were sent. Neither additional socket could be redialed.

## Timing and byte accounting

Times are milliseconds. Total runs from the start of the per-move preflight through verified retirement, including phase persistence and worker observations. Hold starts before asking the client to queue a request for the final checkpoint and ends after the first validated response. It includes any injected interruption at that boundary. Gap is the longest interval between successful client acknowledgements. The clients also sleep about 20 ms between writes. Latency is measured from the queued send to its acknowledgement. The two pre-copy captures can also pause the application. Those interruptions are measured separately and included in the client maxima.

Recovery time starts on entry to recovery or rollback and ends at the first resumed acknowledgement. An interruption before that call, including a deliberately killed receiver, contributes to hold and total. Evacuation runs from the successful attempt to cordon the worker through the final all-namespace inventory. It includes checks of all four or six workloads in that run. The deliberately refused attempt and uncordon are outside that interval.

In this local series, the two live passes and the frozen final pass take complete CRIU dumps. The transport reuses matching 16 KiB blocks from the preceding image. Checkpoint bytes count new logical blocks plus standard-stream descriptors. Disk bytes count new file data. Frame bytes count serialized payloads, including metadata and any protocol compression. They describe one logical transfer per accepted layer. They exclude transport headers, a second hop through the coordinator, recovery retransmissions, rejected partial data, and provider-internal I/O. The final-to-initial ratio compares logical checkpoint payloads. It is not a kernel dirty-page rate.

CPU is the sum of both workers' CPU time divided by elapsed time, in cores. The baseline covers about three seconds of normal writes. Docker samples use cgroup CPU usage and memory.current. Guest samples use uptime times the CPU count less idle time, and total RAM less MemAvailable. Memory is the signed change between per-move start and end samples. It can be negative. These are whole-worker observations including the Kubernetes control plane, clients and unrelated worker activity. They exclude the external coordinator, host overhead and NFS server. They cannot isolate migration-only cost or a simultaneous memory peak. The workstation had variable background load and swap activity during the trials.

## Development failures and limits

The following earlier trials are excluded from the measured series. Corrections were exercised in fresh clusters.

- A prototype inspected the sandbox working directory during application creation. A cold Redis process appeared. Its changed run ID and reset counter failed the continuity test. The handler now validates the explicit bundle and requires a single-use application ticket. The negative test requires a refusal receipt.
- BusyBox tar could not handle a CRIU tmpfs operation. GNU tar was added. An NFS test using root squashing failed to reopen the AOF on restore. The already evicted source could no longer be resumed. A manual forward recovery after checking ownership is excluded from success totals. The current isolated export maps all client requests to the fixture UID and GID.
- A ready EndpointSlice preceded working Service routing. Another run observed a transient connection timeout. The driver now probes through the actual Service and counts failed connection attempts. It never retries an ambiguous write.
- An activated move was left unconfirmed while the source Pod was still terminating. A later local-PV evacuation stopped after six commits when a terminal Pod with a deletion timestamp remained in the API. Retirement now checks the exact UID even when the Pod is terminal or has lost its labels. The inventory keeps unresolved finalizers and terminating UIDs in the remaining set.
- Docker dropped the export container's live address while stopped, blocking a recovery. Recovery now pins the original container and worker identities and rechecks the active network addresses. A separate run completed its checks but exited with a shell error after the running script was edited. That run was discarded.
- The first backup checker attempted to open a read-only AOF for writing. The second failed a digest comparison. An isolated Redis shutdown reproduced the manifest's added end offset with unchanged data segments. The checker now validates that precise edit, compares the complete closed trees and replays a verified tmpfs copy. Neither earlier backup trial is counted.
- The first full attached-disk trial timed out during initial scheduling with zero moves. The scheduler last reported an unbound immediate claim, even though the claim later read Bound. The runner now creates the exact ordinal PVC and checks the binding before submitting the StatefulSet. Both attached-disk trials used that ordering.
- Three guest cluster bring-up attempts failed before migrating an application. Kube-proxy initially lacked the K3s iptables directory in its PATH. runc could not pivot from the initial RAM filesystem. Finally, containerd inherited a restrictive key-generation umask and created private image roots. The guest now supplies the K3s runtime paths, switches to a new ext4 root and starts the service with the normal 0022 umask.
- The first address trial blocked on CRI sandbox inspection during application create. Preparation now cross-checks a CRI list against the sandbox task, cgroup and interface, then verifies full CRI inspection when available. A host-to-ClusterIP trial refused the translated client tuple before freezing. A second host attempt and two in-cluster attempts ended with a connection reset after restore. In the instrumented in-cluster run, the sandbox saw a packet from the destination bridge address and emitted a reset. A narrow exception to guest B's masquerade then preserved the in-cluster flow. The host-to-ClusterIP path remains unqualified. No focused diagnostic run, including a successful round trip in each working configuration, is included in the totals.
- The first multi-container attempt changed the local source snapshot while constructing the replacement and failed a second identity read before freeze. An intermediate rerun was stopped at cluster startup after a conflicting variable name was spotted. The final runner keeps the original observation intact and builds the destination from a separate copy.

The [compatibility matrix](architecture.md) lists the supported runtime profile and explicit exclusions. Follow the [run instructions](README.md#run-the-experiment) and use the matching companion checkout. Keep the raw reports and transaction journals private.
