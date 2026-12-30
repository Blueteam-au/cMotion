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
* Use `--include-volumes` only when the selected member or batch includes storage. The two qualified storage layouts are one retained local PV and PVC per worker for a standalone Pod, or one backend-fenced NFS CSI claim for a single StatefulSet ordinal. Local replication requires the source and destination claim and volume UIDs, disjoint node affinity, empty standby, a complete mount audit and the verified final delta. NFS requires the same claim and volume, driver and node observations and exclusive backend access. Temporary storage access is controlled by the storage protocol regardless of the request.
* Every status result includes the source and replacement Pod UIDs for each confirmed move and whole milliseconds rounded up. An evacuation reports `evacuationClear` only after the final cordoned inventory. It never authorizes worker termination. Private execution identifiers, checksums and credentials stay out of the CRD.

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
