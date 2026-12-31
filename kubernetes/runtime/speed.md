# Native Pod interruption under sustained writes

**The final high-rate 1 GiB Redis profile met the 500 ms target on 11 of 12 moves.** The median gap between acknowledged writes was 484 ms. The longest was 1,474 ms. Both final 2 GiB moves stayed below 999 ms, at 633 and 641 ms. Neither size has demonstrated reliable sub-500 ms interruption.

These are experimental results on two dedicated x86-64 workers on 31 December 2026 UTC. The [runtime](README.md) requires a separate restore handler. The relay connection survives. The Redis connection is drained and reopened through the actual Service. These results do not cover direct TCP continuity, PVCs, controllers or arbitrary existing Pods.

## The second EC2 speed series

The additional 21 trials completed 58 moves and verified 720,701 writes with zero pre-send retries, aborted moves or detected integrity errors. Both directions are included. Each trial began with fresh application state. Different development builds and timing offsets mean that these populations cannot be used to predict a success rate.

| Trials | Workload | Below 500 ms | Below 999 ms | Median hold ms | Median gap ms | Worst gap ms | Worst request ms | Writes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 37–57, all 1 GiB | Mixed | 24/44 | 41/44 | 489.65 | 492.962 | 1,523.778 | 1,522.709 | 483,886 |
| 37–57, all 2 GiB | Mixed | 0/14 | 12/14 | 836.55 | 839.040 | 1,036.814 | 1,016.614 | 236,815 |
| 53, 1 GiB | Spread | 4/4 | 4/4 | 465.6 | 468.551 | 473.612 | 465.348 | 9,732 |
| 55 and 57, 1 GiB | Hot, persistent backend during live writes | 11/12 | 11/12 | 484.0 | 483.996 | 1,474.082 | 1,473.015 | 162,481 |
| 56, 2 GiB | Hot, persistent backend during live writes | 0/2 | 2/2 | 637.1 | 637.067 | 641.113 | 640.047 | 44,140 |

The last three rows are subsets. A pass requires application hold, maximum acknowledgement gap and longest request to **each** stay strictly below the limit. A stopped trial cannot pass. The nearest-rank p95 gap for trials 55 and 57 was 1,474.082 ms. The trial 55 worst gap of 490.524 ms leaves little margin.

The 1 GiB control rates for trials 55 and 57 were 719 and 705 writes/s. The 2 GiB control produced 727 writes/s. A single serial writer updated the first 4 KiB of each 1 MiB record in rotation, touching a hot set of 4 or 8 MiB. The process held the full dataset, and every move received a full scan. The spread test instead sent fresh binary pages at about 116 writes/s, changing 39,862,272 bytes across trial 53. At 2 GiB the earlier spread comparison in trial 48 had gaps of 840.595 and 847.876 ms. These tests leave high dirty rates and independent concurrent clients unqualified.

### What delayed the slowest repeat

On the first move of trial 57, the controller recorded Restoring at 212.4 ms and verified the restored application at 420.8 ms. It observed kubelet Ready at **1,420.8 ms**, committed at 1,434.4 ms, published at 1,462.5 ms and verified the first write at 1,474.1 ms. The wait is consistent with missing one [kubelet relist](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/kubelet.go#L186-L199). An application response alone cannot authorize a Service change.

| Final settings, median per move | 1 GiB, 12 moves | 2 GiB, 2 moves |
| --- | ---: | ---: |
| Whole move | 20.42 s | 31.78 s |
| Initial live copy | 10.81 s | 20.76 s |
| Delta live copy | 312.05 ms | 502.4 ms |
| Final capture | 65.25 ms | 84.25 ms |
| Final transfer and verification | 69.25 ms | 88.25 ms |
| Hold to restore decision, including final capture and transfer | 198.45 ms | 235.15 ms |
| Restore decision to process and application verification | 200.0 ms | 319.4 ms |
| Additional wait for Ready after that verification | 34.0 ms | 27.45 ms |
| Both checks complete to first verified write | 55.7 ms | 55.1 ms |
| Full dataset scan after release | 1.49 s | 3.04 s |
| Busy cores on both workers, including control plane | 1.68 | 2.11 |
| Increase in host memory used across both workers | 2.08 GiB | 4.23 GiB |

Medians need not add up. The worst observed request during pre-copy took 32.335 ms at 1 GiB and 52.822 ms at 2 GiB. The no-migration control used about 0.28–0.29 busy cores across the workers. Memory includes retained checkpoints and filesystem cache. A 2 GiB restore took 554.3 and 554.8 ms from the start of the hold to the application check, before waiting for routing. Adjusting the relist timing alone cannot make those moves pass 500 ms.

| Final settings, combined transfers | Raw page bytes | Unique data and descriptors | Frame bytes |
| --- | ---: | ---: | ---: |
| 1 GiB initial | 13,014,667,264 | 13,014,992,105 | 13,014,994,157 |
| 1 GiB delta | 112,234,496 | 63,064,523 | 55,423,008 |
| 1 GiB final | 66,768,896 | 35,593,567 | 36,769,498 |
| 2 GiB initial | 4,330,463,232 | 4,330,565,496 | 4,330,565,838 |
| 2 GiB delta | 35,606,528 | 19,097,338 | 18,128,080 |
| 2 GiB final | 14,192,640 | 7,462,080 | 7,709,176 |

The two live passes covered 83,950 and 26,230 verified writes respectively across the 1 GiB and 2 GiB groups. In trial 56 the final frames were under 0.21% of the initial wire size. The destination still had to load the unchanged memory locally. No workload disk data moved. This series did not inject a failure or measure recovery time.

### What changed on the dedicated pair

* The new series used a private CRIU 4.3.1, read-mode pre-dumps and an immutable initial image. The receiver started staging the initial frame while the controller wrote the recovery copy. Both the sync and receiver check had to succeed. The [parallel reader](#testing-the-restore-cost-at-1-and-2-gib) used four workers through trial 42 and eight thereafter, including parallel work on fragmented images. On the tuned hosts, transparent huge pages used `madvise` and the loader deferred promotion during premapping.
* Starting with trial 46, selected runs sampled the destination clock before the live delta and measured it again after sandbox preparation. The elapsed interval counters allow a shorter delay between the live delta and the final freeze. The last 1 GiB and 2 GiB settings targeted 900 ms and 1,225 ms respectively. A late sample can defer a hold or stop an attempt. It cannot grant ownership.
* The primed sender computed the immutable ancestry seal concurrently with capture and joined both checks before sending. The stored frame buffer was sized once. The trial driver prepared a fifth frozen-source observation and, for trials 55–57, a single-use release channel. The driver sent the final digest only after the durable Restoring decision. A lost reply never caused a second grant.
* From trial 50 the test server disabled the API watch caches for Services and EndpointSlices. Identically timed trials 49 and 50 saw EndpointSlice confirmation fall from 62.6 and 46.2 ms to about 4.5 ms in both directions. The server also restarted between tests, so this comparison does not isolate causality. Kubernetes can route [consistent lists](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator/interface.go#L34-L56) through a watch cache with [periodic progress requests](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/apiserver/pkg/storage/cacher/progress/watch_progress.go#L30-L105). [Disabling a resource cache](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/apiserver/pkg/server/options/etcd.go#L142-L150) can increase backing-store traffic. Keep this isolated to a disposable test server. The checks continue to require current Service identity and one matching EndpointSlice route.

In the companion checkout see `tests/runtime/pair/speed.md` for the installation, exact profiles, all comparisons and commands to verify `docs/results/2026-12-31-native-speed-large-{trials,moves}.csv`. The public files exclude raw runtime identities and cannot prove continuity without the private journals.

### Local work after the second series

A new, optional `cmotion_pair` reader uses synchronous [Linux UFFDIO_COPY](https://docs.kernel.org/admin-guide/mm/userfaultfd.html) to populate a large anonymous mapping from the sealed local image. The [adapter](../cmd/cmotion-runc/parallel.go) checks the requested method, the immutable parent and a single completion count while the task is stopped. No fault handler remains after resume. The default runtime does not accept the ticket.

Both x86-64 runc tests passed after two live read-mode pre-dumps, with 3,793 updates at 1 GiB and 8,101 at 2 GiB. With identical constructed Redis snapshots in a separate ARM64 guest, the median time from launching CRIU to the first verified write changed from 134.82 to 79.95 ms at 1 GiB and from 169.28 to 130.26 ms at 2 GiB. All 40 restores passed the full scan. This isolates restore cost without Kubernetes or a network handoff. See `tests/runtime/restore/README.md` in the companion checkout. The EC2 results above use the earlier reader.

The second experiment, `PRELOAD_PARENT=1`, starts the destination's private CRIU worker while the source still accepts writes. The [adapter](../cmd/cmotion-runc/preload.go) gives [runc](https://github.com/opencontainers/runc/blob/v1.3.1/libcontainer/criu_linux.go#L751-L768) just the expected pipes, an immutable initial page file and its map. There is no inventory or runnable checkpoint at this stage. The controller waits for the preload receipt before holding traffic. A separate one-use release binds the frozen image, original inode and pipe identities to the waiting container. The reader reuses pages only after checking their final mapping and image offsets. Newer data takes precedence and discarded pages stay absent.

This mode requires the private amd64 build on both workers, verity-enabled storage, read-mode memory tracking and enough memory for the destination to hold its working set before the source freezes. It excludes eager copy. Use the positive and refusal checks in `tests/runtime/restore/README.md` in the testing repository. In a single ARM64 guest the prototype's interval from release to verified write was 39–54 ms at 1 GiB and 59–77 ms at 2 GiB on constructed snapshots. Neither interval includes the source hold, routing or kubelet readiness. Only a two-worker trial can establish the interruption.

The frozen layer has a separate transfer experiment, `PIPE_FINAL=1`. The controller forwards the one-use sender's bytes to the staging worker while saving the recovery file. The [packed reader](../cmd/cmotion-runc/packed.go) accumulates the checksum during receipt and parses only the complete verified frame. The [image installer](../internal/native/protocol.go) overlaps independent block and file hashes for files of at least 1 MiB, joins both before writing, then reopens the file and uses the same buffer for an exact-length SHA-256 readback. No release is allowed before receiver acknowledgement, recovery sync and source freezer verification.

With the real Go workers, local pipes and tmpfs on an ARM64 Linux guest, the median for a synthetic 8 MiB final file was 65.893 ms before these changes, 56.109 ms with forwarding alone and 44.917 ms with both optimizations. Each mode had 12 samples. The 4 MiB medians were 33.564, 28.092 and 22.557 ms. These exclude the live application, SSH, EBS, Kubernetes and restore. Reproduce the control with `bash tests/runtime/restore/relay.sh ../C4-Migrate` in the testing repository.

## First EC2 speed series

In the first series the 1 GiB workload missed 500 ms on every move. Across eight development trials on the same pair of EC2 workers, 21 of 25 committed moves kept both application hold and the longest interval between verified write acknowledgements below one second. A 26th attempt stopped before holding traffic. The median gap on completed moves was 974.52 ms, p95 was 1,976.69 ms and the worst was 1,979.36 ms. The trials verified 203,627 writes with no detected data corruption. There were 71 connection retries before write submission.

In trial 36, the last 1 GiB run in this earlier series, **all six moves** met the 999 ms target. Its worst gap was **983.01 ms**, leaving about 16 ms of margin. An earlier six-move run missed a kubelet update and incurred a 1,976.69 ms gap. This sample is too small and the margin too narrow to promise a sub-second handoff. Further scaling depends on making memory restore faster and avoiding the one-second delay when kubelet misses a status update.

These are measurements from 31 December 2026 UTC. The companion runbook covers installation, the exact settings, public CSV verification and private replay. In a sibling testing checkout see `tests/runtime/pair/speed.md`. The scripts never provision hosts.

### Test environment and workload

We used two dedicated m7i.2xlarge instances in one availability zone, each with eight vCPUs, 32 GiB RAM and an encrypted disposable 22 GiB volume. Worker A ran the control plane, migration driver and writer. Both workers ran Debian 13 x86-64, Linux 6.12.122, K3s v1.34.1+k3s1, containerd, runc 1.3.1, CRIU 4.1.1 and systemd cgroup v2. The tuned runs used nftables packet locking and expedited RCU. These are lab settings with host-wide costs. The existing Docker and Compose paths remain separate.

A standalone Pod runs Redis as PID 1. The destination kubelet creates a new Pod with its own UID, network sandbox and containerd task. The extra RuntimeClass holds create until the controller authorizes restore. A client keeps one TCP connection to a relay, which opens a separate backend connection through a stable ClusterIP for every write in this series. One request waits in the relay at cutover. A failed connect can be retried before sending any application bytes. The client never resubmits a write after an ambiguous reply.

The test keeps 1,024 records of 1 MiB each under a 3 GiB limit. There is no Redis persistence. The 512 MiB test uses 512 records. Each Lua transaction increments a counter, updates a rolling checksum and writes and reads back a 4 KiB range. Client and server compute the chain independently. We check the Redis run ID, task identity, hostname, counter, chain, dataset marker and latest updated range while held. Initial and final scans plus a scan after **every** move check all records through the Service. A scan fetches each record with its counter in one Redis transaction, so concurrent writes can continue. The scan validates every record at its observed count. It does not take a global snapshot.

- **Hot** cycles through the first 4 KiB of each key. It changes 4 MiB of a 1 GiB dataset and independently hashes the remaining random bytes. The client waits about 20 ms between writes, or 1 ms for **hot-fast**. The final no-migration interval produced 5,869 acknowledgements in 8.021 seconds, about 732/s. This is a single serial writer.
- **Spread** transmits a different binary 4 KiB value with each request. It advances to the next range after every pass over the keys. The untouched data is reproducible from a random seed page in each in-memory record. An independent reader checks the seed digest, reconstructs every original byte and applies the expected updates. The client waits about 8 ms between writes. Trial 35 changed 41,390,080 bytes (39.47 MiB) without revisiting a range and reached 116 writes/s in the control. No trial rewrote the full GiB on each pass.

### First series results for large workloads

A move qualifies only if **both** hold and gap are strictly below the limit. The hold runs from the driver's request to stop forwarding until the client verifies the first post-restore write. The maximum acknowledgement gap per move includes client pacing, both pre-copies, the hold and any connection retries. Request latency runs from send to verified reply. The table reports the median move and the worst individual gap. Percentiles use nearest rank. Each consecutive out/back pair moved the same application between workers. Development builds, offsets and settings changed between trials.

| Pair trial | MiB | Load | Initial / final transfer mode | Committed / attempted | Below 1 s | Median hold ms | Median gap ms | Worst gap ms | Writes |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 27 | 512 | hot | Hash / blocks | 2/2 | 1 | 1,469.55 | 1,479.42 | 1,988.60 | 1,658 |
| 28 | 1,024 | hot | Hash / blocks | 2/2 | 0 | 1,783.80 | 1,785.43 | 1,790.29 | 2,374 |
| 29 | 512 | hot | Verity / blocks | 2/2 | 2 | 684.25 | 697.19 | 701.27 | 1,802 |
| 30 | 1,024 | hot | Verity / blocks | 2/2 | 2 | 951.40 | 958.26 | 968.94 | 2,505 |
| 31 | 1,024 | hot-fast | Verity / blocks | 2/2 | 1 | 1,469.05 | 1,469.10 | 1,979.36 | 25,584 |
| 32 | 1,024 | hot-fast | Verity / packed | 2/2 | 2 | 967.80 | 967.26 | 969.07 | 25,686 |
| 33 | 1,024 | Incomplete record | Verity / packed | 1/2 | 1 | 965.90 | 966.35 | 966.35 | 14,477 |
| 34 | 1,024 | hot-fast | Verity / packed | 6/6 | 5 | 974.55 | 974.65 | 1,976.69 | 61,538 |
| 35 | 1,024 | spread | Verity / packed | 4/4 | 4 | 970.05 | 975.07 | 977.49 | 10,105 |
| 36 | 1,024 | hot-fast | Verity / primed | 6/6 | 6 | 974.95 | 974.24 | 983.01 | 61,358 |

All 29 completed moves at 512 MiB or larger in this first series exceeded 500 ms. The reduced initial verification cost was useful, but these are successive trials with different relist timing. They cannot isolate a causal effect for each optimization.

### Where the six moves in trial 36 spent time

| Observation | Median | Range |
| --- | ---: | ---: |
| Whole move, including preparation and retirement | 22.02 s | 19.55–23.70 s |
| Initial live copy | 13.04 s | 9.45–13.92 s |
| Delta live copy | 365.45 ms | 249.8–395.1 ms |
| Final capture | 77.65 ms | 66.2–90.1 ms |
| Final transfer and verification | 95.8 ms | 57.9–113.7 ms |
| Hold start to restore decision | 232.7 ms | 191.7–258.9 ms |
| Restore decision to verified runtime and application | 558.45 ms | 498.9–594.0 ms |
| Runtime observation to kubelet Ready observation | 84.2 ms | 27.8–114.2 ms |
| Ready observation to first verified write | 112.85 ms | 110.4–118.0 ms |
| Dataset scan after resumption | 1.42 s | 0.94–1.97 s |

The restore interval includes the worker call, ancestry checks, runc, CRIU, shim startup, CRI observation and Redis proof. The Ready check and runtime check overlap. Capture and transfer are part of the first 232.7 ms. The rows are medians of individual intervals and should not be added. On this build, even eliminating the final transfer entirely would leave the median restore and witness interval alone above 500 ms.

The maximum request took 981.946 ms. During pre-copy the worst request took 568.998 ms. All 32 failed connection attempts in the final run occurred during the first pass of move three. A similar burst of 39 occurred on the third move of trial 34, with a 793.531 ms pre-copy request. The client never lost its relay connection. The runs do not establish uninterrupted direct Redis TCP sessions.

| Six moves combined | Raw CRIU page bytes | Transferred checkpoint bytes | Frame bytes |
| --- | ---: | ---: | ---: |
| Initial | 7,998,652,416 | 7,998,706,626 | 7,998,707,652 |
| Delta | 60,129,280 | 33,621,091 | 27,826,877 |
| Final | 49,233,920 | 23,773,023 | 24,623,527 |

The client confirmed 33,675 writes during the two pre-copy passes. The first pass ranged from 1,036.53 to 1,323.61 MiB of raw pages. The final stop still captured 4.58–11.78 MiB. Checkpoint bytes include unique file data and descriptors. Frame sizes include encoding overhead and exclude SSH and network headers. The 1 GiB figure is application data, distinct from the memory image, write volume and transfer volume.

Median CPU use across both workers was 1.887 busy cores during a move, compared with 0.357 in the no-migration interval. The median increase in used host memory was 2.62 GiB per move. Images, cache, the client and control plane contribute to these host measurements. These figures cannot isolate the agent's peak resource use. These speed trials transferred zero workload disk bytes. The recovery frames do use temporary disk. No fault was injected to measure recovery time in this series.

## How the hold got shorter

1. Keep the writer running for two CRIU memory pre-dumps and prepare a fresh destination Pod and sandbox in parallel with ordinary client traffic. Use the default runc handler for the first Pod. Keep the replacement out of the Service with distinct labels until the commit decision. The destination kubelet creates and later manages the replacement, including its new UID and containerd shim.
2. Estimate the next kubelet relist before requesting the hold. The [Generic PLEG implementation](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/pleg/generic.go#L219-L244) records the interval between starts separately from relist duration. The lab samples the two counters, process start time and accumulated intervals through an exact-path read-only proxy. It intersects timing windows on the controller's monotonic clock. The estimate only determines when the hold starts. A relist, metric value or timeout never authorizes release, publication or retirement. This adds preparation time. Missing a relist can still add about one second to the hold.
3. Pre-open one-use worker calls with fixed arguments. Send each decision over a private pipe and wait for an acknowledgement bound to the exact record **after** the existing ownership file has been validated, synced and replaced under the controller lock. Defer only the duplicate evidence copy during cutover. On an ambiguous reply, inspect the authoritative transaction. A rollback still requires an explicit rollback decision.
4. Check the frozen task while staging the immutable final frame. A separate durable frame write, receiver verification and source check must all succeed before advancing. Reuse matching 4 KiB blocks of CRIU page files. In tracked page mode, the versioned ancestry digest includes ordered SHA-256 checksums of 256 KiB ranges, computed by up to four readers for ordinary images. File names and lengths, metadata and the parent digest remain bound. The receiver verifies reconstructed files and the full chain. Both the release path and the OCI create path re-read and verify the chain. A changed ancestor or mismatched mode prevents restore.
5. Overlap independent Pod, Service and EndpointSlice reads. Verify the same application via a short-lived worker helper bound to the expected CRI task, cgroup, sandbox, UTS and network namespaces. For the smaller 4 and 16 MiB Redis values, hash the entire binary body in 128 KiB ranges and compare with independent redis-cli reads at both ends of the trial. The Redis run ID, Memcached nonce, PID 1, hostname, counter and rolling write chain protect against false success from a fresh process. A post-restore kubectl exec and direct CRI receipts corroborate the kubelet view.
6. Require Ready, the expected UID, matching execution evidence and the exclusive route. The held client performs a read-only probe through the real ClusterIP before it sends the queued write. Only read-only probes can be retried after an uncertain response. The old source stays frozen until retirement. A typical move takes several seconds overall because the clock alignment, staging, old Pod retirement and final audit sit outside the hold.

The two worker changes are explicit operator choices. [CRIU 4.1.1](https://github.com/checkpoint-restore/criu/blob/v4.1.1/Documentation/criu.txt#L412-L423) supports a native nftables packet lock. It avoids the [iptables compatibility cleanup](https://github.com/checkpoint-restore/criu/blob/v4.1.1/criu/net.c#L3178-L3205). Packet locking stayed enabled. [Expedited RCU](https://docs.kernel.org/admin-guide/kernel-parameters.html) reduces grace-period latency and can increase CPU usage, real-time latency and energy costs. The [kernel setting](https://github.com/torvalds/linux/blob/v6.12/kernel/ksysfs.c#L185-L204) applies to the whole worker. Neither change is installed automatically by cMotion.

## Changes to the transfer path

The [pair-only receiver](../cmd/cmotion-runc/bulk.go) accepts exactly three named initial image files over the private worker transport. It bounds the inventory to 1 MiB, the pagemap to 8 MiB and the raw page file to 1,536 MiB for the 512 MiB and 1 GiB workloads. The separate 2 GiB profile requires fs-verity and permits up to 3,072 MiB of initial pages. The larger stream has its own header and size limit. The ordinary message limit remains 56 MiB. Delta and final images retain the 24 MiB bound. A missing file, mode change, unexpected size, digest mismatch or trailing data prevents acknowledgement.

For a large initial image, the tuned path enables [Linux fs-verity](https://docs.kernel.org/filesystems/fsverity.html) independently on each worker. It uses a private ext4 filesystem backed by an ephemeral tmpfs file. Both machines remeasure the file using the [kernel interface](https://github.com/torvalds/linux/blob/v6.12/include/uapi/linux/fsverity.h). The ancestry digest binds the measurement, the file length and the other metadata. The one-time kernel integrity setup happens before the hold. A plain replacement cannot match the immutable measurement even if its data is identical. The alternative full hashing path uses up to eight readers for the initial file and rereads every extent when verifying the ancestry.

For the final layer, [packed mode](../cmd/cmotion-runc/packed.go) transmits a bounded manifest and raw unique blocks, retaining block hashes, a frame checksum, reconstruction checks and the full chain. Priming builds the index of the preceding copy while the source is live, waits for a transaction-specific signal, and sends the final data without compression. Priming only changes the timing of index construction. Neither the index nor a sender receipt authorizes restore.

### Why the lazy-restore result is separate

We tested local CRIU 4.3.1 on a disposable ARM64 Linux guest with a synthetic process holding 1 GiB of data, a random in-memory nonce and a SHA-256 checksum. On a complete local dump the lazy restore command returned in 4–11 ms across six verified restores. The local fault handler finished supplying the pages about 163–292 ms after starting. Returning from the command did not establish completion. This probe excluded transfer, kubelet and Service publication.

The [CRIU dump path](https://github.com/checkpoint-restore/criu/blob/v4.1.1/criu/mem.c#L200-L228) records clean pages in an incremental checkpoint as parent references. The [image writer](https://github.com/checkpoint-restore/criu/blob/v4.1.1/criu/page-xfer.c#L427-L466) gives those references a different flag from pages the [fault handler](https://github.com/checkpoint-restore/criu/blob/v4.1.1/criu/uffd.c#L645-L655) can load lazily. In a separate synthetic parent-image experiment, the daemon handled **zero** pages in four verified restores. Returning from restore took 261–423 ms. An unsupported combination of both flags failed to produce an application acknowledgement. A later, separately patched CRIU 4.3.1 test in an emulated x86-64 guest fetched all 262,347 inherited pages. The command returned in 119 ms but the fault handler took about 9.88 seconds. The paired runtime uses neither that image transformation nor lazy faults. Depending on the frozen source to serve pages after cutover would also change recovery and retirement requirements. See [CRIU lazy migration](https://criu.org/Lazy_migration).

## Testing the restore cost at 1 and 2 GiB

The second series reduced the median restore and application check from 558.45 ms in trial 36 to 200 ms in trials 55 and 57. This comparison includes several changes. It uses a private four- or eight-reader patch to [CRIU 4.3.1](https://github.com/checkpoint-restore/criu/blob/v4.3.1/criu/pagemap.c) to load large, disjoint ranges of local, uncompressed parent pages before resuming the task. The [adapter](../cmd/cmotion-runc/parallel.go) checks the installed binary, the immutable initial image and the completion log before allowing resume. The worker requires a single matching receipt tied to the target container, Pod UID and transaction. All page readers finish before that receipt. A separate option selects [read pre-dump mode](https://github.com/checkpoint-restore/criu/blob/v4.3.1/Documentation/criu.txt#L168-L183) on the live passes and checks both inventories. Neither option affects the standard runtime.

| Single-guest control | Data | Result |
| --- | ---: | --- |
| x86-64 runc, two live pre-dumps, final frozen checkpoint, new OCI ID | 1 GiB | Verified 4,031 rotating writes. The frozen page image was 2.18 MiB. |
| Same x86-64 test | 2 GiB | Verified 8,463 rotating writes. The frozen page image was 3.78 MiB. |
| ARM64 Redis, eight guest CPUs, four restores per mode | 1 GiB | Median start of restore to first verified write fell from 254.91 to 150.23 ms with four readers. |
| Same ARM64 test | 2 GiB | Median fell from 605.83 to 233.75 ms. |

The x86-64 control used CPU emulation and actual incremental images. It checked a random token, a full memory checksum and an open descriptor at offset 137 with the source still frozen. The faster ARM64 guest lacks CRIU kernel dirty tracking. Its Redis comparison used parent references constructed from one complete checkpoint, a stable process ID within one guest and a local loopback writer. Those controls exclude capture, transfer, kubelet and Service handoff. They cannot establish a migration latency or predict whether a move will meet 500 ms.

The 2 GiB Redis trial requires precisely two moves, a 5 GiB Pod limit and an immutable parent. The first two rows use the earlier four-reader build. The eight-reader build also passed both offline x86-64 checks with 4,144 and 6,658 updates respectively. See `tests/runtime/restore/README.md` and `tests/runtime/pair/speed.md` in the companion checkout for the controls, build and paired test.

## Smaller reference workloads

On 31 December 2026 UTC, **all 80 moves in four tuned 20-move trials** held the application and interrupted acknowledgements for less than 500 ms. The median hold was **442.25 ms**, the median maximum acknowledgement gap was **453.43 ms**, p95 was **478.62 ms** and the worst gap was **486.85 ms**. The longest measured request took **466.68 ms**. The trials verified **28,261 writes** with zero application connection retries or detected integrity failures. Median total duration was **7.86 seconds** per move.

Each trial moved the same process to the other worker and back ten times. We selected the timing offset on shorter development runs. The fourth trial followed an extension of the memory fixture and included a no-migration control. All four used CRIU dirty tracking, page reuse, parallel verification, native nftables packet locking and expedited RCU.

| Trial | Application | Offset ms | Verified writes | Median total s | Median hold ms | Median gap ms | Worst gap ms | Max request ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| pair-18 | Redis + 4 MiB | 675 | 7,047 | 8.04 | 440.35 | 451.43 | 463.56 | 443.43 |
| pair-19 | Redis | 675 | 7,049 | 7.99 | 440.05 | 447.92 | 459.34 | 439.19 |
| pair-20 | Memcached | 675 | 6,731 | 7.81 | 441.30 | 451.87 | 469.24 | 448.76 |
| pair-23 | Redis + 16 MiB | 660 | 7,434 | 8.16 | 461.25 | 474.41 | 486.85 | 466.68 |


### Memory and worker cost on the smaller fixtures

| Application | Median final capture ms | Median final transfer ms | Median final frame bytes | Median busy cores across both hosts |
| --- | ---: | ---: | ---: | ---: |
| Redis + 4 MiB | 43.90 | 45.60 | 251,191 | 1.061 |
| Redis | 44.10 | 37.45 | 100,563 | 1.040 |
| Memcached | 43.85 | 18.15 | 26,783 | 1.043 |
| Redis + 16 MiB | 44.50 | 57.95 | 256,083 | 1.129 |

The 80 moves transferred 682,899,611 initial, 26,011,515 delta and 43,632,056 final bytes of unique checkpoint data and descriptors. The corresponding protocol frames occupied 502,435,276, 4,788,174 and 13,022,162 bytes before transport overhead. The largest request latency observed in pre-copy samples was 106.54 ms. A pre-dump can briefly stall a writer. The two pre-dumps ran under live writes.

For Redis with an additional 16 MiB random value, median raw page images were 50,847,744 bytes initially, 847,872 in the second pass and 1,089,536 at the final stop. The initial image grew from 24.3 to 56.6 MiB over 20 moves. Redis memory, allocator state and page residency all contribute. This growth needs longer soak tests. The payload is a fixed, independently hashed value alongside a small continuously changing write chain. It does not model a workload dirtying 16 MiB every pass.

In pair-23 an 8.024-second control interval with the same writer and no migration used 0.101 cores. The difference from median CPU usage during a move was about 1.03 cores. The median change in used memory across both workers was +110.5 MiB per move versus +2.75 MiB during the control. These measurements include the control plane, client, retained tmpfs image chains, page cache and unrelated host activity. They cannot isolate the agent's peak memory or CPU.


### Effect of tuning at 16 MiB

| Trial | CRIU network lock | Expedited RCU | Offset ms | Below 1 s | Below 500 ms | Median gap ms | Worst gap ms |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 23 | nftables | Yes | 660 | 20/20 | 20/20 | 474.41 | 486.85 |
| 24 | nftables | No | 480 | 10/10 | 0/10 | 653.20 | 780.81 |
| 25 | nftables | No | 660 | 0/4 | 0/4 | 1,468.72 | 1,487.81 |
| 26 | Default | No | 260 | 20/20 | 0/20 | 871.71 | 965.22 |

The same timing offset that worked on the tuned pair missed the status cycle on both directions with ordinary RCU. Retuning the offset reduced the interruption. The default-host comparison still used cMotion's optional handler, the timing driver and a relay.

## First series coverage and stops

The numeric export includes ten local ARM64 guest trials with 52 commits and 36 x86-64 pair trials with 306 commits. The pair trials verified 304,123 writes. Of those 306 moves, 283 kept both measures below one second and 199 below 500 ms. The local trials verified 14,944 writes, with 39 moves below one second and none below 500 ms. Do not treat the mixture of small, large, calibration and validation workloads as a single reliability sample.

- Two initial copies exceeded the then-current image limits. Trials 13 and 14 preserve two and three committed moves respectively. The next copy failed while the writer remained active, before publishing a destination.
- Trial 33 stopped after preparing the return sandbox. The relist estimate arrived too late for a safe timing window. The controller had neither requested a hold nor released the candidate. The last committed owner remained authoritative. The timing driver now samples again at most twice before refusing. For all three stops only the verified write prefix through the last resumed acknowledgement is counted.
- An earlier local run lacked the worker proof binary at the hold, and a separate local setup stopped at the free-space guard. They yielded no completed moves. An early collector format mismatch was resolved by replaying the retained worker data. No inferred durations, missing handoffs or duplicate transactions enter the CSVs.

No volume, controller, multi-container, direct TCP, evacuation, crash or database guarantee follows from these tests. The [earlier EC2 campaign](ec2.md) covers other profiles, recovery and storage. Its 216 committed moves and the [Docker baseline](../validation.md) are separate populations. Keep general-purpose live execution disabled.
