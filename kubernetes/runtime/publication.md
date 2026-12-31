# Recovering the first write through a Service

A successful restore proves that a process is running. It cannot tell a new coordinator whether an interrupted client has already changed application state. The [decision journal](../cmd/cmotion-decision/relay.go) and an independent validation relay experiment with this boundary. The first profile uses imported, single-container, storage-free Redis members of a two-member Deployment and StatefulSet. A [second profile](#recovering-a-queued-write-on-an-imported-statefulset) adds first-write verification for a mounted claim.

## Protocol

1. Before the migration starts, declare the supervised relay. The transaction ID is unique in the authority. The relay keeps a single writer connection on loopback. It opens a new backend connection through the member's existing Service for each write. At cutover it queues a request without sending it to Redis and returns the current count and rolling checksum with the transaction ID.
2. The driver evicts the frozen source through the API, confirms retirement and restores the application with its readiness gate closed. A successful `Commit` requires matching process and application evidence. The driver records `Publishing` before setting its own readiness condition.
3. Verify the same destination UID, container, controller revision, configuration, original resident data and healthy peer. Require the exact dedicated, shared and, where applicable, headless Services and EndpointSlice memberships. Persist `Resuming`, including the destination routes. This gives the relay permission to submit the queued request once.
4. The writer checks the new count and checksum. It retains that first reply in memory and pauses again. Persist `Activated` only if the reply is the exact next step from the held state. Continuous writes may resume after this record. Recheck retirement, traffic, readiness and budget health before the final owner and evacuation cursor change.

## Recovery

| Observed state | Allowed action after live checks |
| --- | --- |
| `Publishing` with a closed gate and held request | Verify the gated Pod, then publish with Pod UID and resource version preconditions. |
| `Publishing` with the expected gate already open | Inspect the destination and route, skip the status patch and record the same proof. |
| `Resuming` with a held request | Recheck the route, retired source and unchanged in-memory state. Release just the queued request. |
| `Resuming` with a retained reply | Compare the reply with Redis and any unread response still in the pipe. Record activation without another write. |
| `Activated` with a retained reply | Match the saved acknowledgement exactly, then reopen the writer. |
| `Activated` with the same live stream | Check the retained first reply and bracket a live Redis read with two progress samples from the relay. Verify the rolling checksum across all three. Leave the stream running. |
| Unknown, conflicting, missing or unsupported | Stop. Never restore a second process, retry the application write, infer success or thaw a retired source. |

The driver requires the original cluster namespace, exclusive authority lock, exact CRI task, PID, parent shim, sandbox and source absence. A change in a matching Service, pool membership, application identity, immutable ConfigMap or peer blocks recovery. The relay and its pipes must survive loss of the coordinator. It has no permanent receipt store. A lost backend response can leave the write ambiguous. General application clients, direct sessions, multi-container Pods, storage, worker loss and partitions have no such recovery guarantee.

## Timing and reproduction

In the matching `cMotion-testing` checkout, use the publication profile in `tests/runtime/README.md`. A dedicated cluster and the external relay are mandatory. Do not point the fixture at an existing workload.

* `holdMs` covers the coordinator's wait from the start of the hold through confirmation of the first write. After a lost acknowledgement this is a conservative upper bound on time to that write.
* `relayHoldMs` measures the independent relay's monotonic time from queuing through acknowledgement. It excludes the subsequent wait to stream additional writes. Compare `maxGapMs` and `maxLatencyMs` for client effects, including any second pause.
* `publicationRecoveryMs` measures coordinator restart through verification immediately before reopening or confirming the stream. A crash after durable activation can have a recovery interval outside the original hold. The summary keeps it separate from the time needed to recover the evacuation queue.

Two independent checks protect the results. The Go state machine validates the permitted transitions, immutable identity, route membership and first acknowledgement. The companion reporter replays the complete checksum sequence, compares the inspection with the positive or negative controls and reconciles the raw Pod inventories and the final ownership journal.

## Observed Docker Desktop results

Two disposable K3s runs on 30 December 2026 UTC completed 24 moves, six deliberate rollbacks and 97,302 checked writes. There were two connection retries before any application bytes were sent. No integrity error was detected. Each run also exercised a refused budget, failed transfer, terminated receiver, source-frozen rollback, interruption after eviction and evacuation recovery.

| Trial | Writes | Publication recoveries | Median coordinator hold (ms) | Worst client gap (ms) | Worst request (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ordinary retirement | 48,959 | 6 | 8,959.3 | 10,063.094 | 10,041.078 |
| CRI stop, concurrent verification and interrupted live stream | 48,343 | 7 | 7,167.05 | 9,074.022 | 9,052.133 |

Across the 16 controller moves using this handshake, median relay hold was 8,346.999 ms. Thirteen interruptions during publication took a median 1,545.5 ms to recover. Six cases recovered an acknowledged, paused first write. Two of those had the acknowledgement still waiting in the pipe. In a seventh case the stream had already resumed when the coordinator died. The relay advanced 30 writes between samples during recovery. No move met the one-second target. These are failure-injection trials on a single shared Linux kernel.

To isolate these results, copy `2026-12-30-local-native-publication-{trials,moves}.csv` from `cMotion-testing/docs/results` into an empty directory, then run `python3 -B tests/runtime/aggregate.py --series local-native DIRECTORY` from that checkout.

## Recovering a queued write on an imported StatefulSet

For the [single-replica controller experiment](controller-import.md), `CLAIM_IMPORT=1 PUBLISH_CRASH=1` replaces `RESTORE_CRASH=1`. Leave `STREAM_CRASH` and `STATS_ROLLBACK` off. This profile uses a pre-existing static NFS CSI export and a matching in-memory Deployment. Each has a dedicated writer. The return evacuation interrupts both controllers during first-write publication.

On the StatefulSet the destination is already the only authorized client of the new export instance. The origin, stopped export, new grant and active publication must agree on backend and binding. The journal requires fresh mount and [CSI observations](csi.md#optional-statistics-for-a-mounted-filesystem) at `Resuming` and `Activated` as well as the normal storage stages. A supervisor that has lost contact with the writer cannot authorize another write.

The Redis relay pauses again after receiving one reply. While paused, the controller checks the original execution, in-memory checksum chain, open descriptor, position, manifest and all AOF files. It hashes the old prefix independently of the suffix. The [Go verifier](../internal/localproof/aof.go) checks that the suffix length and digest match exactly one transaction from the pinned script. It contains a counter increment and the new checksum inside one MULTI/EXEC. A different database, AOF rewrite, other writer, changed grant, truncated record or duplicated append prevents activation. The verifier never writes or reconstructs a data file.

The ordinary run loses the controller after it requested release and before it read the reply. Recovery must match the unread response, retained relay acknowledgement and on-disk evidence without reissuing the request. With `AOF_ACTIVATION=1` the controller instead dies after recording `Activated` and before unpausing the stream. Recovery reads the disk again and compares the new observation to that saved record. The relay and the volume must survive. The experiment cannot recover a missing relay or an ambiguous response from the database. It does not establish persistence through server power loss or allow arbitrary Redis clients.

### Measured bound-volume recovery

Two Docker Desktop runs on 30 December 2026 UTC completed 16 commits including four StatefulSet moves and four Deployment moves. They include six deliberate rollbacks, 14 controller deaths, two receiver deaths and two dial retries before sending data. The four clients per trial verified a combined 51,539 writes, including 10,793 from the StatefulSet and 12,304 from the Deployment. No integrity error was detected.

| Return move fault | Relay hold (ms) | Coordinator hold (ms) | Recovery before streaming (ms) |
| --- | ---: | ---: | ---: |
| Deployment with a queued write | 9,614.713 | 9,619.2 | 1,247.6 |
| ReadWriteOnce with an unread reply | 12,941.262 | 15,933.1 | 4,914.0 |
| Deployment with readiness published | 10,124.374 | 10,125.4 | 1,329.7 |
| ReadWriteOncePod with a saved acknowledgement | 13,485.868 | 13,503.6 | 2,850.3 |

Each of the four StatefulSet moves verified one additional 125-byte transaction. The median coordinator hold on these four moves was 15,462.75 ms and the worst request took 16,184.334 ms. The independent relay clock ends at the first reply. The controller can only confirm it later, and the writer waits for disk checks before releasing subsequent writes. No commit met the one-second goal. The companion files are `2026-12-30-local-native-bound-release-{trials,moves}.csv`.

## HTTP publication with a surviving frozen source

The optional `HTTP_RECOVERY=held` and `HTTP_RECOVERY=lost` runs exercise the [live standalone template](admission.md#prepare-the-actual-standalone-pod), one dedicated Service and a single independently supervised HTTP writer. The [worker grant](withdrawal.md) must still belong to the exact restored task. The source stays frozen across publication. A crash does not grant permission to release it.

| Durable phase | Allowed observation on recovery | Evidence before proceeding |
| --- | --- | --- |
| `Publishing` | Original or destination-only selector, gate closed | Original UID, version, configuration, complete route inventory and frozen source. The selector update is conditional on the saved original object. |
| `Switching` | Destination-only selector, gate closed or ready | Same narrowed Service revision and exact held or serving membership |
| `Resuming` | Writer held, or first reply retained | Destination is the sole ready endpoint. The first write must advance the counter and file position exactly once with the expected checksum. |
| `Activated` | First reply retained, or writes continuing | Check the saved release and a fresh process sample. For an active stream compare its sequence between independent client samples. |

The controller distinguishes an unread response from an unissued write by asking the surviving writer. It cannot retry an ambiguous application request. The HTTP server must still have the original process identifier, memory digest and open descriptor. Before completion the journal requires a later client acknowledgement in the same checksum chain, retirement of the source task, restoration of the original selector and renewed route verification. The dedicated client can stay connected to its local relay. It opens a Service connection per write.

The qualification ends if the writer disappears, the source is no longer frozen when inspection requires it, a different ready endpoint appears, or controller state cannot be reconciled. These tests cover the listed interruptions with surviving workers, journal and relay. They make no claim about arbitrary network traffic or recovery from simultaneous failures.

### Measured HTTP recovery

On 31 December 2026 UTC, two Docker Desktop runs with K3s v1.34.1 completed 48 moves and eight deliberate rollbacks. The four workloads accounted for 169,431 checked writes, nine retries before sending application data and no detected integrity failures. Each run used 19 API requests, 13 migration controller kills, two request coordinator kills and one interrupted receiver. The HTTP client made 41,808 writes across the runs. Its original process moved 12 times.

| Measurement for committed HTTP moves | Minimum (ms) | Median (ms) | Maximum (ms) |
| --- | ---: | ---: | ---: |
| Total duration | 13,347.7 | 14,874.25 | 18,124.9 |
| Relay through first reply | 4,478.948 | 4,914.378 | 6,481.647 |
| Controller through confirmation | 4,486.2 | 4,926.05 | 7,839.7 |
| Controller through a subsequent verified write | 4,750.1 | 5,153.45 | 7,950.6 |
| Maximum client gap per move | 4,499.078 | 4,935.385 | 6,501.771 |
| Maximum request latency per move | 4,478.993 | 4,914.436 | 6,481.665 |
| Publication recovery, eight interruptions | 853.8 | 1,200.2 | 2,344.0 |

After one interruption the first HTTP write had already succeeded in 6,195.278 ms. The coordinator confirmed it after 7,839.7 ms. The next gap in the write stream was 1,742.108 ms. A single hold figure would miss the pause after the first acknowledgement. No trial achieved a sub-second hold.

For the 12 HTTP moves, initial, delta and final checkpoint frames totalled 25,253,128, 5,385,269 and 6,680,926 bytes respectively. The median final to initial unframed byte ratio was 0.426. These runs used no disk volume. Worker CPU consumption across the moves ranged from 0.4134 to 0.6309 cores and worker memory deltas ranged from 69,132,288 to 100,241,408 bytes. These whole-worker measurements include background activity on a shared kernel.

The companion files are `2026-12-31-local-native-http-publication-{trials,moves}.csv`. Use the [same aggregation procedure](#observed-docker-desktop-results) with this file pair. To reproduce the trials, use application commit `25896d5` and companion commit `7bfa794` with the two commands in `tests/runtime/README.md` from the results revision or later. Twenty altered copies of the private evidence were refused, including changes to the first-write offset, selector, gate, live route and checksum chain. The two runs exclude an older run whose private records were lost during a workstation restart and an interrupted attempt.
