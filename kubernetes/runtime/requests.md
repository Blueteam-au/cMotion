# NativeMigration requests on a disposable cluster

The experimental executor needs a live writer, a traffic fence, access to both workers and the original private ownership journal. A request alone supplies none of these. This profile adds a separate, opt-in namespaced `NativeMigration` resource to the [runtime experiment](README.md). It is independent of the `Migration` and `MotionWorkload` resources for registered host workloads. The normal installer leaves this resource out.

## Request and ownership

The plugin must see a marked `motion-runtime` namespace and the lab RuntimeClass. It reads the current API inventory and pins the namespace and RuntimeClass UIDs, the requested object, both Node UIDs, and each original Pod. A volume-bearing member additionally needs explicit inclusion of the bound claim and PV. A node request covers the entire worker and requires `--all-namespaces`. A controller request in the first profile covers one settled replica. The testing cluster is disposable and has no unrelated workloads eligible for execution.

The [CRD](requests.yaml) makes the spec and terminal status immutable using a [transition rule](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#transition-rules). Only the controller can report progress through the [status subresource](https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#status-subresource). The controller checks the object against a new inventory. The decision journal records the accepted identity before admitting any transaction. [Conditional JSON patches](https://kubernetes.io/docs/reference/using-api/api-concepts/#updates-to-existing-resources) compare both UID and resourceVersion. A lost status response can be reconciled by reading the same request again.

The controller reuses the existing transaction checkpoints, storage and routing fences, application identity and first-write checks. Evacuation requires the same ordered queue and final inventory clearance. A published commit requires the corresponding durable decision and the actual replacement identities. A submission, readiness transition or fresh process alone cannot complete the request.

The API is restricted to a private experiment. Anyone who can submit a request to a live executor can interrupt the lab workloads. Limit create and read permissions to trusted lab operators, reserve status updates for the coordinator and keep discovery and runtime access separate. Kubernetes [resourceNames](https://kubernetes.io/docs/reference/access-authn-authz/rbac/#referring-to-resources) cannot constrain top-level create. Never grant broad request creation, install the lab worker credentials in tenant Pods or run this executor against a shared cluster.

## Build and exercise

With Go 1.25 or later and kubectl, build the experimental tools from the application checkout.

```sh
make native-runtime native-cri
go test -race -tags cmotion_request_fault ./kubernetes/cmd/cmotion-request
go test -race ./kubernetes/internal/nativejob ./kubernetes/cmd/cmotion-request \
  ./kubernetes/cmd/cmotion-decision ./kubernetes/cmd/kubectl-cmotion
```

Use the companion `cMotion-testing` checkout on the same feature branch, the prerequisites in `tests/runtime/README.md` and Docker with privileged disposable K3s workers. Start from the application checkout. Choose a fresh private output directory for each run.

```sh
export CMOTION_SRC="$PWD"
cd ../cMotion-testing
export NATIVE_REQUESTS=1 LOCAL_API=1 DIRECT_CRI=1 AUDIT_OCI=1 AUDIT_ROUTES=1 RESTORE_CRASH=1
CSI=0 NODE_RUNTIME=1 tests/runtime/local.sh /tmp/cmotion-request-memory
CSI=0 NODE_RUNTIME=1 LOCAL_PVC=1 AUDIT_MOUNTS=1 LOCAL_CRASH=after-publish \
  tests/runtime/local.sh /tmp/cmotion-request-local
CSI=1 NODE_RUNTIME=1 AUDIT_MOUNTS=1 AUDIT_CSI=1 NODE_STATS=1 IMPORT_CONTROLLERS=1 \
  CLAIM_IMPORT=1 EXEC_LAYOUT=1 MOUNT_CONFIG=1 ACCESS_MODE=ReadWriteOnce \
  tests/runtime/local.sh /tmp/cmotion-request-nfs
python3 -B tests/runtime/report.py /tmp/cmotion-request-local
```

The runner installs the CRD and [two API roles](request-rbac.yaml) inside its own short-lived cluster. The plugin submits real requests. A separate Go coordinator reconciles only the specific name and UID selected by the trusted test driver. The driver executes each admitted operation with the same private writer, restore and storage protocols as the other runtime trials. There is no background watcher or production installation. Creating a resource outside the runner does not start migration.

## Interface

These are examples of the calls made inside a qualified run. Use the worker names from this profile. An evacuation starts after the driver cordons `worker-b` and accounts for all lab members. The operator's bare host syntax and `kubectl get migrations` continue to address registered Docker workloads.

```sh
kubectl cmotion move pod/solo -n motion-runtime --to worker-b --native-lab --dry-run
kubectl cmotion move deployment/web -n motion-runtime --to worker-b --native-lab
kubectl cmotion move statefulset/store -n motion-runtime --to worker-b --native-lab --include-volumes
kubectl cmotion evacuate node/worker-b --to worker-a --all-namespaces --native-lab --include-volumes
kubectl get nativemigrations -n motion-runtime
kubectl describe nativemigration "$name" -n motion-runtime
```

* `--native-lab --dry-run` prints the exact proposed scope and creates nothing. The ordinary `--dry-run` without `--native-lab` continues to produce a diagnostic plan.
* `--wait=false` prints the newly created object. Its successful exit only confirms submission. Default waiting requires a terminal API result and succeeds only on verified `Committed`. A refused or rolled-back request exits nonzero. `--timeout` stops the wait and leaves the coordinator in charge of active work.
* Use `--include-volumes` only when the selected member or batch includes storage. A standalone Pod can use retained local storage. A single StatefulSet ordinal can use a backend-fenced NFS CSI claim or the staged guest disk described below. Local replication requires the source and destination claim and volume UIDs, disjoint node affinity, empty standby, a complete mount audit and the verified final delta. NFS requires the same claim and volume, driver and node observations and exclusive backend access. Temporary storage access is controlled by the storage protocol regardless of the request.
* Every status result includes the source and replacement Pod UIDs for each confirmed move and whole milliseconds rounded up. An evacuation reports `evacuationClear` only after the final cordoned inventory. It never authorizes worker termination. Private execution identifiers, checksums and credentials stay out of the CRD.

### Move an attached StatefulSet disk

The [independent-kernel experiment](csi.md#staging-and-release-in-the-vm-lab) can also use the request API. Use matching checkouts and a new output directory on an ARM64 host. The runner installs the CRD and two short-lived roles on its own private loopback cluster. Only the coordinator and test supervisor have the corresponding permissions. The submitter cannot report a result.

```sh
CMOTION_SRC="$PWD" GUEST_MEMORY_MIB=1536 ATTACH=1 AUDIT_MOUNTS=1 AUDIT_CSI=1 \
  CSI_STAGE=1 ACCESS_MODE=ReadWriteOnce LOCAL_API=1 DIRECT_CRI=1 AUDIT_OCI=1 \
  AUDIT_ROUTES=1 RESTORE_CRASH=1 NODE_RUNTIME=1 NATIVE_REQUESTS=1 \
  ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-guest-request
```

For an attached member, `spec.members[].disk` carries the driver UID, initial VolumeAttachment UID, both CSINode UIDs and the filesystem access mode. The API intent also binds the original claim and volume UIDs. These identifiers are checked again against the active writer, published disk, kernel mount observations and provider registrations. Only the isolated staged `vdisk.cmotion.test` volume qualifies. Both ReadWriteOnce and ReadWriteOncePod require independent exclusive ownership. An unknown driver, unnamed or unhealthy attachment, registration change, alias or extra consumer blocks the request.

After the handoff, the reporter reads the live API again. It checks the exact new VolumeAttachment UID recorded by the storage journal, reversed worker roles, both registrations, unchanged driver, mode, claim and PV, and the running controller-owned task. A rollback requires the original attachment. The evacuation retains one pinned registrar DaemonSet Pod and requires all application tasks, their sandboxes, publications and stages to leave the source. Clearing this worker still requires a late route and API inventory check. The test does not issue a drain, power operation or forced detach. Never use a production storage endpoint for the fixture.

The [controller import](controller-import.md#import-a-staged-disk-on-independent-workers) adds `CLAIM_IMPORT=1 IMPORT_CONTROLLERS=1 EXEC_LAYOUT=1 MOUNT_CONFIG=1` to this guest profile. The first request must agree with the attachment and both Pod identities recorded before the RuntimeClass existed. During evacuation the disk moves before the Deployment. This leaves a memory-only member for the deliberate stale-owner control within the 30-second runtime evidence window. A sample that expires still fails the check.

The [attached disk trials](disk-stage.md) included 95 API requests in ten runs. The extra controller check before scheduling and the authorized UID at mount time require cooperation from the guest provider.

### Keep the binding of a local claim

Only the [mutable affinity experiment](affinity.md) can request a change of local PV placement. It still requires the original `--include-volumes` opt-in. The additional `--retain-local-claim` flag selects one retained local filesystem. It cannot be combined with a standby or used on controllers. For a dry run of the immutable request, run the following on the isolated cluster with a matching lab identity.

```sh
kubectl cmotion move pod/inventory-cache -n motion-runtime --to worker-b \
  --native-lab --dry-run --include-volumes --retain-local-claim
kubectl cmotion evacuate node/worker-b --all-namespaces --to worker-a \
  --native-lab --dry-run --include-volumes --retain-local-claim
```

The second example assumes a complete outward move of the enrolled workloads and a cordoned worker B. A retained request fixes both original binding UIDs and both resource versions. The coordinator must see the same placement as the previous committed owner, then the exact new placement after activation. A different version or marker prevents public success even when a Pod appears Ready. The short-lived identity for changing placement is separate from the requester and reporter.

## Permissions and recovery

The lab requests [short-lived ServiceAccount tokens](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_create/kubectl_create_token/) for the submitter and status coordinator. Each gets separate local client configuration. The submitter may create, read and list requests. The coordinator may read requests and patch their status. Both need global workload and storage visibility for evacuation and alias checks. The [authorization tests](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_auth/kubectl_auth_can-i/) include denials for Pod creation, eviction, status changes to Pods, Node and PV changes and Secret reads. Keep this access on disposable clusters. The separate test driver still requires cluster administration and privileged access to the workers.

The credential-free `cmotion-decision` process records a pending job before the coordinator writes `Running`. A matching acknowledgment is mandatory before `Preparing`. When the first job is present, subsequent work requires another exact request. An evacuation pins its queue and both Node incarnations. The driver checks actual application identity, resumed writes and consumption of the source. The coordinator verifies the original namespace, RuntimeClass and Nodes and compares kubelet readiness, restart counts, container IDs and controller UID with the durable owner. It rechecks the active volume owner before updating status. For evacuation it repeats the all-namespace API check and compares retained driver identities after the runtime and storage queue checks. The API and runtime offer no atomic snapshot across those reads. A clearance is a point-in-time result.

If the create result is uncertain, use the name printed on stderr to look up the original job. Do not submit another name. A stale UID, incomplete plan, changed owner, unrecognized storage or missing status confirmation stops the path. During an interrupted handoff, keep the original journal, checkpoint data and traffic fences. Use only the recovery boundaries in the [runtime design](architecture.md). Deleting a request cannot undo the migration. If the API write succeeded and local acknowledgment was interrupted, the coordinator can reconcile the same immutable job and result without dispatching new work. The fault-enabled lab kills that process at both admission and completion. Its evidence is checked independently against the saved transactions and each queue position.

### Diagnosing a request that remains open

1. Check `kubectl get nativemigration "$name" -n motion-runtime -o yaml` against the submitted name, UID, membership and Node identities. An absent status can mean the request has no executor. A `Running` status can outlast the coordinator.
2. Check the original journal and gate before taking any recovery action. A pending admission or completion with an already published status needs acknowledgment of the same version. A different object or a conflicting status requires investigation. Never discard a journal, clear a fence or reconstruct the job from the current Pod name.
3. For a node request, compare the [source runtime](node-runtime.md), retained DaemonSets, Pod UIDs across namespaces, VolumeAttachments, kubelet volume status and EndpointSlices. A source reference that appears after the queue cleared can still block the final API status. Resolve its real owner first. An application may already be serving on the destination.
4. For a disputed PVC check the [claim and volume](claim-state.md) and [worker observations](mounts.md). A matching PVC name is insufficient. For the local profile compare the active and standby UIDs and the mount namespace evidence separately.
5. In this disposable profile, if an active operation cannot be reconciled, keep the traffic hold and preserve private evidence. Isolate the lab and let the runner tear down its own cluster. Do not submit the same move under another name or cold-start a copy.

## Local request validation

On 30 December 2026 UTC, nine complete runs on the [local K3s pair](local-native.md) exercised **74 NativeMigration requests** through the plugin. There were 36 individual commits, nine committed return evacuations with four members each, and 29 deliberate single-move rollbacks. Across 72 committed moves the clients verified 296,161 writes, including 9,322 on a separate sidecar client. Three dials retried before sending bytes. No integrity failure was detected. These workers shared one Linux kernel. The [independent EC2 trials](ec2.md) predate the request API.

Each row includes all four workloads and one round trip. Durations are in milliseconds. Cleanup is the post-move runtime observation and wait inside evacuation. It can outlast every application hold.

| Added condition | Requests | Verified writes | Median hold | Evacuation | Cleanup |
| --- | ---: | ---: | ---: | ---: | ---: |
| Memory pilot | 8 | 27,585 | 5,134.3 | 81,325.6 | 25,787.2 |
| Existing controllers with NFS ReadWriteOnce, pilot | 8 | 27,644 | 5,729.45 | 73,475.9 | No runtime audit |
| Local volume, interrupted after publishing the directory | 8 | 27,532 | 7,460.0 | 77,724.2 | 12,096.0 |
| Existing HTTP Pod with a guarded restore | 9 | 36,221 | 5,579.0 | 114,986.7 | 54,332.1 |
| Existing controllers with NFS ReadWriteOncePod and a first-write check | 8 | 30,470 | 6,587.25 | 84,733.9 | 691.4 |
| Existing controllers with NFS ReadWriteOnce and retained driver UIDs | 8 | 31,392 | 5,599.25 | 92,062.7 | 13,918.7 |
| Local volume, interrupted before retiring the old directory | 8 | 35,603 | 7,184.2 | 119,910.7 | 51,421.1 |
| Restartable init sidecar | 9 | 37,738 + 9,322 | 6,340.1 | 121,377.0 | 56,623.9 |
| Existing controllers with NFS ReadWriteMany, exclusive writer | 8 | 32,654 | 6,006.6 | 98,935.3 | 18,599.5 |

**Observed interruptions.** Median total time was 11,567.25 ms. Median, 95th percentile and worst hold were 6,480.6, 13,839.1 and 15,494.4 ms. The longest client gap was 15,502.953 ms with a maximum request latency of 15,480.305 ms. No hold or gap met the one-second goal. The four moves with local storage had a median 11,099.55 ms hold. The eight with NFS had a median 13,684.15 ms hold. Evacuation duration includes preflight and cleanup after writes resumed. Clients kept their connections to the test relay, which opened new backend connections.

**Recovery.** The tests killed 67 migration coordinators, 18 API coordinators and nine receiving processes. Each trial lost one admission and one completion acknowledgment. Median reconciliation took 907.5 and 239.7 ms respectively. The median evacuation cursor recovery was 1,766.8 ms. The 45 interrupted commits with a recorded in-move recovery took a median 2,120.3 ms to recover. An unreserved start and a full evacuation under an exhausted budget were refused in every trial.

**Transfer and load.** Initial, second and final checkpoint frames totalled 76,273,407, 19,227,379 and 26,333,838 bytes across commits. The median final to initial byte ratio before framing was 0.3936. These runs used block reuse on leave-running checkpoints. Dirty-page tracking was off. Local disk frames totalled 1,920,212, 13,868 and 22,184 bytes in the same three passes. NFS reused the original export. Median combined worker CPU was 0.4548 cores during moves and 0.337 cores at baseline. Median worker memory change was 75,456,512 bytes, including cache. These samples include K3s and the applications.

**Changes during testing.** The first three pilots predated separated API identities. The NFS pilot also preceded the final volume-owner recheck and full source CRI inventory for this driver. The six subsequent runs included 156 authorization checks. Of the 106 saved runtime inventories across eight runs, 42 covered a three-task CSI node driver. The last two NFS runs also pinned its controller and Pod in the queue journal. The final three runs additionally proved that even the reporter could not rewrite a terminal result and that a source EndpointSlice appearing after queue clearance prevented publication. After UID-conditional removal of that test object the existing request completed.

**Excluded attempt.** The initial local-volume pilot stopped before the first local preparation record. The request validator had compared a Node UID to a composite worker key that also includes boot and mount namespace identity. No local move committed. The fixed code checks both identities separately. The runs above include both subsequent local recovery cases. Altered copies of completed records were refused for wrong hold, destination, membership, acknowledgment version and driver or late-route evidence.

The companion checkout contains `docs/results/2026-12-30-local-native-requests-{trials,moves}.csv`, the profile commands in `tests/runtime/README.md` and the independent verifier. Run `python3 -B tests/runtime/aggregate.py --series local-native` there to verify the entire follow-up series.
