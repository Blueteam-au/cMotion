# Native Kubernetes validation

On 29 December 2026 UTC, two EC2 workers ran a single-container synthetic ledger under K3s. **40 of 49 attempts committed**, including three completed by recovery. The client observed every committed UID transition in order. Nine attempts rolled back. There were no detected continuity or data integrity failures. These trials are separate from the [earlier Docker and Compose results](../validation.md).

## Results by build

Ordinary commits exclude injected controller failures. Hold starts before persisting the hold intent and ends on gateway activation acknowledgement. Total starts at transaction preparation after initial checks and includes observed source retirement. Times are milliseconds.

| EC2 series | Ordinary commits | Median total | Median hold | Longest hold | Holds below 500 | Other outcomes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| memory | 0 | — | — | — | — | 1 CRIU refusal |
| memory2 | 6 | 4,273 | 310.5 | 347 | 6 | 1 recovered commit, 1 restore rollback |
| pvc | 16 | 4,833.5 | 342 | 500 | 15 | 1 recovered commit, 1 restore rollback, 2 agent fault rollbacks |
| pvc-sqlite | 5 | 4,625 | 380 | 540 | 4 | Independent reader hit a lock after the fifth commit |
| pvc-final | 10 | 4,732.5 | **387** | **422** | 10 | 1 recovered commit, 1 restore rollback, 2 pre-copy refusals, 1 standby fault rollback |
| Combined | 37 | 4,745 | 357 | 540 | 35 | 3 recovered commits, 9 rollbacks |

The [49 receipts](handoffs.csv) include transaction, UIDs, in-memory startup ID, sequence, offset, hash, pre-copy decision, bytes and timings. Blank timing fields mean unknown or inapplicable. Bytes count unique checkpoint payload blocks before JSON, compression and transport, plus logical file bytes. Incomplete attempts can omit unacknowledged transfers.

## What clients observed

A separate Pod sent alternating GET and POST requests approximately 20 ms apart over one connection to a ClusterIP Service. The Service selected a stable gateway outside the migrating Pod. Each write advanced a hash chain and descriptor offset. The client checked every response and rejected connection replacement. An independent script checked [logged client samples](clients.csv) against a replay from the initial hash and compared observed route order to receipt UIDs. Totals stop at the last saved sample per run. They include time between moves, pre-copy and deliberate faults.

| Series | Verified writes | Read probes | Longest response gap, ms | Maximum latency, ms |
| --- | ---: | ---: | ---: | ---: |
| memory | 450 | 451 | 81.434 | 61.285 |
| memory2 | 950 | 951 | 2,456.373 | 2,436.244 |
| pvc | 4,950 | 4,951 | 3,805.316 | 3,785.160 |
| pvc-sqlite | 2,250 | 2,251 | 560.647 | 540.472 |
| pvc-final | 2,050 | 2,051 | 3,658.698 | 3,638.535 |

Across the ten ordinary final-build crossings, the median response gap at a UID change was 401.479 ms and the longest was 430.394 ms. The worst full-run gap included rollback. A client connected directly to the moving process would not have this guarantee.

## Transfer and overhead

The ten ordinary final-build moves took two to five live passes. Their combined live and final checkpoint payloads were 83,738,447 and 25,116,337 bytes. Live and final append-only deltas were 66,690 and 10,010 bytes. Closed SQLite databases added 626,688 bytes at cutover. Median final capture and relay to the controller took 128.5 ms, transfer onward and restore 163 ms, and kubelet readiness observation 69.5 ms. The median estimated pause was 691 ms. The lab scans full CRIU dumps and reuses matching blocks. Even a live pass can delay requests.

During a separate six-move interval in the pvc series, [one-second samples](overhead.csv) of /proc/stat and MemAvailable covered 19 pre-move and 39 migration samples per host. Mean busy cores rose from 0.082 to 1.319 on the controller worker and 0.064 to 0.177 on the other worker. Mean available memory fell from 30,251 to 30,053 MiB and from 30,737 to 30,735 MiB respectively. These are whole-machine observations including Kubernetes, exec, the client and other activity. They do not isolate CRIU or predict overhead for a production workload.

## Failure and storage checks

* The initial containerd AppArmor profile denied a temporary mount during CRIU feature detection. The source remained available. Subsequent lab agents explicitly requested unconfined AppArmor. Host defaults stayed in place.
* Controllers killed during restore rolled back in 2,335, 3,675 and 3,462 ms of recovery work. Interruptions after the commit decision finished in 2,563, 2,663 and 2,320 ms. The last activation acknowledgement was lost. Its hold is unknown and its client switch gap was 394.573 ms. The first two recovered holds were 808 and 1,195 ms.
* Disconnecting the destination exec stream rolled back in 3,258 ms. Killing the standby agent initially left the source serving with a blocked journal. After adding exact terminated-container checks, explicit recovery took 773 ms, excluding time spent diagnosing the failure. Repeating the stop rolled back automatically in 1,448 ms. Neither test authorized takeover after loss of an active worker.
* The first SQLite verifier encountered a busy database on the fifth move. A separate read confirmed integrity and the expected entry. The final build added bounded lock waits. All four database copies passed offline integrity checks and all rows matched independently replayed records. The final owner held 2,054 records and its retired counterpart held the first 1,621. The two earlier SQLite copies held 2,347 and 484. Both pre-SQLite ledger copies also matched, with 5,297 and 2,618 entries. All 35 recorded final ledger prefix hashes matched offline replay, including stopped images later rolled back.
* Local ARM64 trials independently exercised a missing volume flag, a deliberately divergent receiver file, controller interruption and convergence refusals. The divergent prefix was refused before hold. A local client startup race and a non-executable image build were excluded from performance results. The harness now checks Service readiness, a live write and executable permissions.

## Environment and limits

Two m7i.2xlarge workers in us-east-1a ran Debian 13, kernel 6.12.122+deb13-cloud-amd64, K3s v1.37.4+k3s1, containerd 2.3.8-k3s1, runc 1.6.0 and CRIU 4.3.1. Worker A hosted the API server and plugin. The final EC2 plugin SHA-256 prefix was `5a04fe06cad4b514` and the imported OCI index prefix was `634d80372de5f326`. Instances launched at 22:33:18 UTC. Termination was requested at 22:48:41. Both IDs reached terminated and by 22:49:25 no tagged instances, volumes, interfaces, security groups or keys remained.

The EC2 series used evolving development binaries. Subsequent changes include recovery during standby creation, explicit unknown hold reporting, Service and EndpointSlice identity checks and tighter scheduling and resource validation. The [last local ARM64 run](local-handoffs.csv) used the updated checks on two K3s 1.34.1 nodes sharing one LinuxKit kernel. Ordinary holds were 635 and 298 ms. The guard rolled back interruptions during preparation and restore and completed a committed decision. Those five results are excluded from the EC2 counts. See the [lab guide](README.md) for reproduction. The results cover one small cooperative ledger, two dedicated directories on separate workers, and a stable gateway. They say nothing about arbitrary Pod adoption, direct socket continuity, open SQLite transactions, large databases, CSI fencing or node evacuation.
