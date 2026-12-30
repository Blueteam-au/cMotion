# Local controller and storage validation

On 30 December 2026 UTC, seven complete runs on Docker Desktop produced **72 committed moves, 21 intentional rollbacks and 253,426 verified writes**. No integrity failure was detected. No application hold or client gap was below one second. Keep these results separate from [the earlier local runs](validation.md) and [the independent EC2 workers](ec2.md). The containers share one ARM64 LinuxKit 6.10.14 kernel. They use K3s 1.34.1, containerd 2.1.4, runc 1.3.1 and CRIU 4.3.1.

## Why controllers take longer

A new standalone Pod can wait in an allocated sandbox while the original still serves requests. A controller owns creation of its replacement. In this experiment the controller must accept a real PodDisruptionBudget-aware eviction, the frozen source must retire, and the correct replacement must be admitted, scheduled and started on the other worker. A StatefulSet must also reuse the ordinal and Pod name. Neither a second writable replica nor a cold start counts as a handoff.

Kubelet [sets a two-second minimum](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/kuberuntime/kuberuntime_manager.go#L76) and [applies it before stopping a container](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/kubelet/kuberuntime/kuberuntime_container.go#L795-L798). A process frozen to preserve its last checkpoint cannot handle graceful termination. The [CRI StopContainer request](https://github.com/kubernetes/cri-api/blob/v0.34.1/pkg/apis/runtime/v1/api.proto#L1197-L1203) supports a zero timeout. On [containerd 2.1.4](https://github.com/containerd/containerd/blob/v2.1.4/internal/cri/server/container_stop.go#L125-L190) this goes directly to SIGKILL.

The optional disposable test exercises that irreversible stop only on an already terminating, frozen, specifically identified Redis task with a durable acknowledged eviction and a complete sealed checkpoint. There are no writable volumes or lifecycle hooks in this profile. The driver checks the full container ID, runtime, owner, Pod UID, deletion state, grace period, configuration and the durable decision. A timeout or ambiguous eviction cannot authorize the stop. Recovery waits for ordinary cleanup. In every case the old runtime task and populated cgroup must disappear before release. **Do not apply this experiment to general Pods.**

The three profiles used the same imported two-member Deployment and two-member StatefulSet. Each included a move of each member in each direction. The controller died after the outbound Deployment eviction in each test. Those three moves used normal retirement during recovery. The table separates them to compare the other seven moves per profile. All moves count toward the overall results. Times are medians in milliseconds.

| Profile | Moves | Confirmed retirement | Frozen to Restoring | Hold | Longest client gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| Normal kubelet termination | 7 | 2,146.8 | 4,091.1 | 8,591.8 | 8,599.763 |
| Immediate CRI stop after eviction | 7 | 577.1 | 2,762.3 | 7,340.8 | 7,353.894 |
| Same stop with concurrent execution proof | 7 | 550.7 | 2,341.3 | 6,856.2 | 6,855.442 |
| Recovery following eviction | 3 | 2,141.2 | 3,700.3 | 7,976.1 | 7,977.246 |

In the concurrent profile, the seven ordinary intervals from Frozen to Restoring included eviction (311.9 ms), retirement (550.7 ms), reservation (846.5 ms), sandbox creation (487.6 ms) and checks before restore (194.0 ms). These individual medians need not sum to the median interval. The stop request itself took a median 182.7 ms within retirement. The controller used a single-use release and checked the task and memory witness while waiting for kubelet ContainersReady. The readiness gate remained closed until both proofs succeeded. Every return of a controller member also tested loss of the coordinator after restore and before commitment. Recovery inspected the existing task without repeating the restore.

These short sequential runs include machine load, controller scheduling, readiness propagation and injected failures. The differences are observations from this workload. They do not establish a general speedup.

## Full run measurements

Each trial included its own failed transfer, interruption with the source frozen and PDB denial. Each rollback restored the original writer. Across the seven trials, the runner killed 58 coordinators and seven receivers. This includes seven interrupted evacuation cursors and 29 cases where recovery inspected a restored task. The driver refused a cold start and unsafe evacuation in each trial. Two dials retried before sending any request bytes. No ambiguous application write was retried.

| Milliseconds | Samples | Minimum | Median | p95 | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| Committed transaction | 72 | 9,533.9 | 11,771.2 | 16,720.2 | 20,720.7 |
| Final application hold | 72 | 3,340.3 | 6,862.4 | 11,417.7 | 13,924.2 |
| Longest interval between acknowledgements | 72 | 3,344.952 | 6,866.707 | 11,435.448 | 13,923.903 |
| Slowest request | 72 | 3,324.851 | 6,845.091 | 11,413.664 | 13,902.348 |
| Slowest pre-copy request | 72 | 251.071 | 371.741 | 507.136 | 700.371 |
| Forward recovery | 44 | 993.8 | 2,205.75 | 6,203.0 | 6,620.4 |
| Rollback recovery | 21 | 672.0 | 1,124.7 | 1,403.2 | 1,552.0 |
| Full evacuation | 7 | 53,519.0 | 80,471.5 | 92,749.2 | 92,749.2 |
| Evacuation cursor recovery | 7 | 1,306.6 | 1,429.5 | 1,889.4 | 1,889.4 |

Two-worker median CPU consumption was 0.3141 cores at baseline and 0.55425 during committed moves. The highest per-move average was 0.9111 cores. Median combined memory change was +73,967,616 bytes. These are worker cgroup observations, including cluster activity. The client controller on the workstation and separate NFS servers are excluded.

| Bytes for committed moves | Initial | Second | Frozen final |
| --- | ---: | ---: | ---: |
| Logical checkpoint | 437,185,279 | 142,011,673 | 199,587,791 |
| Encoded checkpoint | 93,249,009 | 18,608,513 | 26,625,144 |
| Local disk | 565,625 | 3,375 | 7,250 |
| Encoded local disk | 755,360 | 6,768 | 11,924 |

These runs used leave-running checkpoints and incremental transfers. LinuxKit did not provide the qualified dirty-page tracking used on EC2. Median final logical payload was 39.71% of initial, ranging from 22.84% to 93.18%. The ratio measures transmitted changes. A large final payload remains possible.

## Workloads and failures

* The original standalone catalog Pod, one Deployment and one StatefulSet profile and three controller timing profiles contributed 34 moves of applications running before the Kubernetes RuntimeClass and webhook existed. The independent in-memory identity, resident random data, count and checksum survived replacement. All moves used a new UID, a destination runtime adapter, application-specific witnesses and controlled traffic.
* The local volume test interrupted the coordinator immediately before publishing the staged final directory. Recovery completed with one writer. Two earlier attempts failed during restore when the GNU tar path change hid the worker's network restore utilities. Both attempts are excluded from the seven complete trials. The corrected search path retains the K3s helper directories. A failed restore remains a failure.
* The dynamic NFS CSI ReadWriteOncePod trial verified driver identity and capability evidence on both workers. The storage moves held writes for 12,702.4 and 13,924.2 ms. After retirement, the original, restored snapshot and direct clone used three distinct volumes. Each replayed the same 5,072 writes to the expected checksum. The offline exercise took 17,332.5 ms. These writes are already counted. The experiment relies on an exclusive NFS server fence. CSI capabilities and access modes alone cannot provide that guarantee.

Use the matching `cMotion-testing` checkout and the run profiles in `tests/runtime/README.md`. To reproduce this table from the two original CSVs, run the following in that checkout.

```sh
dir=$(mktemp -d)
cp docs/results/2026-12-30-local-native-{trials,moves}.csv "$dir/"
python3 -B tests/runtime/aggregate.py --series local-native "$dir"
```

## Repeated round trips

Two further trials completed **40 moves, six intentional rollbacks and 119,780 verified writes** in two round trips per application. No data error was detected. The coordinator was killed 16 times and the receiver twice. Five dials retried before sending bytes. The median hold was 6,171.15 ms. No hold or maximum client gap was below one second.

| Profile | Commits | Writes | Median hold (ms) | Worst client gap (ms) | Maximum latency (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Existing controller members, CRI retirement and concurrent verification | 24 | 82,718 | 6,342.6 | 8,971.323 | 8,949.669 |
| Existing standalone catalog and [reservation checks](admission.md) | 16 | 37,062 | 5,665.55 | 8,774.668 | 8,753.690 |

Sixteen of the 24 moves in the first profile moved imported Deployment and StatefulSet members. In the second profile four moves preserved the running catalog and four moved the other standalone application. All eight standalone moves matched both a Kubernetes admission preview and the actual unscheduled replacement. The negative control refused an altered pending Pod before scheduling. An earlier eight-move development run lacked the final RuntimeClass and negative-control checks and is excluded.

For these two trials alone, repeat the CSV commands above with `2026-12-30-local-native-repeated-{trials,moves}.csv`. Run the aggregator with `--series local-native` and no directory to combine all published `local-native` campaigns.

## API eviction previews

The [eviction preview](evictions.md) ran against one fresh K3s pair per trial. In each trial two web Pods received unconfirmed results while their PDB had zero disruptions available. All four other application Pods passed. Web writes advanced 45 and 48 times, respectively, without changing the exhausted PDB or the original Pod identities. With one slot per controller, both Deployment and both StatefulSet members passed their individual previews. The driver then serialized real moves and audited the queue again after interruption.

| Profile | Commits | Writes | Median hold (ms) | Worst client gap (ms) | Maximum latency (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| One round trip, kubelet retirement | 12 | 47,126 | 8,377.8 | 8,865.925 | 8,845.221 |
| Two round trips, immediate CRI stop and concurrent verification | 24 | 80,459 | 6,318.5 | 8,076.611 | 8,055.102 |

The second run also re-read controller identities and revisions around every preview. Across both trials, 36 committed moves had a median hold of 6,533.75 ms and median duration of 11,208.55 ms. No client gap or hold met the one-second objective. Six rollback cases, 18 coordinator kills and two interrupted receivers were exercised. Two connection attempts retried before sending application bytes. No integrity failure was detected. Use `2026-12-30-local-native-eviction-{trials,moves}.csv` to isolate these results.
