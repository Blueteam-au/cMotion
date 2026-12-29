# Kubernetes live validation

On 29 December 2026 UTC, Pods sent requests through Kubernetes Services while cMotion moved Docker and Compose workloads between two AWS hosts. **All 95,160 writes and 17 registry uploads passed verification.** The 2 GiB ledger exceeded the 999 ms pause target on every move.

| Scope | Host receipts | Commits | Stopped before hold | Guard rollbacks | Verified writes | Persistent pings | Uploads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Final binaries (J, trials 038–043) | 21 | 19 | 2 | 0 | 32,449 | 25,125 | 3 |
| Entire run (A–J, including development builds) | 91 | 82 | 6 | 3 | 95,160 | 74,139 | 17 |

All 183 requests in `cmotion-system` reached a final state. There were 86 readiness checks and 97 move requests. Six moves failed before a host transaction began. The other 91 matched a controller receipt by transaction ID, workload and owner generations.

## What a user experienced

The controller applies the pause limit to an **estimate** before cutover. A measured hold starts when the controller requests a traffic hold and ends when the proxy acknowledges activation. Of the final build's 19 commits, 11 met the 999 ms limit. The median hold was 987 ms.

The table covers the whole run and excludes six deliberate controller interruptions. Of the 79 commits without guard recovery, 53 met the limit.

| Workload | Fixture | Commits | Holds ≤999 ms | Median hold | Longest hold |
| --- | --- | ---: | ---: | ---: | ---: |
| `demo` | Ledger, 1 GiB RAM, 1 GiB disk | 15 | 14 | 954 ms | 1,039 ms |
| `sqlmap` | SQLite, 1 GiB RAM, 1 GiB disk | 14 | 8 | 999 ms | 1,089 ms |
| `bulk` | Ledger, 2 GiB RAM, 4 GiB disk | 16 | 0 | 1,586.5 ms | 1,757 ms |
| `pocket` | Compose API, four workers, five volumes | 13 | 12 | 912 ms | 1,010 ms |
| `registry` | OCI registry, 4 GiB disk | 21 | 19 | 773 ms | 1,096 ms |

In trial 027, restoring `bulk` took 900 ms and the final transfer took 344 ms. The measured hold was 1,502 ms. Clients can also wait during pre-copy. In trial 041, one `demo` request took **9,564.9 ms** and its longest gap between ping responses was **8,493.4 ms**. Measure client timeouts with a representative workload before scheduling maintenance.

## A sustained evacuation

In trial 041 the same clients followed all five workloads from `b` to `a` and back. On the third leg, `bulk`, `demo` and `pocket` moved. The registry stopped before the hold and SQLite stayed on `b`. Over 370 seconds, the clients verified 22,486 writes, 17,191 pings and one 214,433,792-byte upload.

The registry's last pass spent 354 ms on disk readback. The residual transfer estimate of 17 ms fit the 100 ms target. The **total estimate of 1,025 ms** exceeded the 999 ms limit. The plugin reported three confirmed moves out of five and stopped.

After the upload finished, a new evacuation selected the two remaining workloads (042). The registry declined again at a 1,039 ms estimate. A client downloaded the entire blob before and after, verified both hashes and made 809 metadata requests on the same connection. A separate SQLite move committed with a 984 ms hold (043). The registry stayed healthy on `b`. All five workloads passed host health checks before teardown.

## Other failure and recovery tests

| Trial | What happened |
| --- | --- |
| 004 | Revoked the operator's RoleBinding mid-move. The host committed locally. After access returned, the operator recovered the exact receipt. It also recovered the archived result after ownership changed again. |
| 005 | Of two moves queued against the same owner generation, one committed. The other and a stale request returned `OwnerChanged`. A separate test rejected a stale generation after a round trip to the same host. |
| 007–008, 010–011, 030–031 | Interrupted the Compose controller during restore or commit. The guard rolled back all three restore interruptions and completed all three commit decisions. Its longest hold was 3,048 ms. |
| 029 | The client timed out after two seconds. Restarting the operator during pre-copy left exactly one request, one matching receipt and one new owner. |
| 032, 038 | A 450 ms limit left no room after the configured reserves. The first check stopped the batch without a host transaction. A separate 750 ms check passed. |
| 034–035 | Three moves committed. Registry pre-copy stopped at a 56 ms residual estimate against a 50 ms target. A fresh plan selected the registry and SQLite. Both moved with the availability profile. |
| 036–037, 039–040 | Removed the next workload's destination permission after all five checks passed. The operator refused its move. The first commit stood. Restoring the policy and rerunning selected only the four remaining workloads. |

The requester could not change registrations or status, delete requests or mutate a submitted spec. An isolated namespace test rejected a request more than ten minutes old while its owner generation was still current. A concurrent operator could not acquire the controller's configuration lock.

## Verification and setup

- Two `m7i.2xlarge` instances in one US East (N. Virginia) zone ran Debian 13, Linux `6.12.122+deb13-cloud-amd64`, Docker CE 29.10.2, runc 1.5.3, CRIU 4.1.1 and HAProxy 3.0.11. cMotion used stopped staging, automatic recovery, full disk scans and destination readback.
- Host `a` ran K3s `v1.37.4+k3s1`, kubectl 1.37.4, the systemd operator and HAProxy. It stayed online even after its applications moved. The five selectorless Services and EndpointSlices kept their identities and versions during the combined trials. Neither client Pod restarted. This test covered host workloads, with no Pod rescheduling, Node drain or PVC migration.
- The [live fixtures](https://github.com/Blueteam-au/cMotion-testing/tree/8739b8c11aca6e82eddd9b7c90e336984955e4f1/tests/live) supplied the applications, proxy and verifiers. Clients used cluster DNS without retries. Ledger writes used fresh connections. Each ledger also received pings over one connection per trial, without reconnection. Verification replayed the ledger across trials and checked process identities, file offsets, memory and payload hashes, and SQLite integrity. An independent Compose audit compared checksums and sequence numbers on five mounted files.
- Each registry upload used one connection through the final download. The verifier checked all 11,361 range acknowledgements (1,489,108,992 bytes) and each downloaded blob's SHA-256 digest. The [read-only Job](examples/verify-demo.yaml) independently followed two backend changes in separate runs of 613 and 725 responses. See the [guide](README.md) to repeat this smaller check.
- A separate Kubernetes 1.34.1 API-server test moved a real ledger with two writes and an 897 ms hold. That test, simulated endpoints and the isolated expiry namespace are excluded from the K3s counts.
- Both EC2 instances started at 13:55 UTC. At 15:07 UTC, checks by resource ID and lab tag confirmed that both had terminated and that the attached volumes, network interfaces, temporary security group and key pair were gone.

## Evidence

The [host receipts](results/handoffs.csv) summarize one transaction per row. The [write and ping results](results/clients.csv) and [upload results](results/uploads.csv) summarize one client session per workload per trial. Routes give observed traffic order. Blank fields mean the measurement was unavailable or the phase was never reached. A rolled-back move can still have a verified upload.

Development started at cMotion `b5637c4`. Build labels A–I identify intermediate revisions. Build J used Go 1.26.1, `CGO_ENABLED=0`, `-trimpath` and `-buildvcs=false` for Linux amd64. The SHA-256 prefixes were `012589fc8215` (cMotion), `d217d3c9a096` (operator) and `6738a9c3c65c` (plugin).
