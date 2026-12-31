# Native workload inspection and PID 1 restore

The plugin can inspect an existing Kubernetes workload using read-only API calls. The [disposable lab](#run-the-experiment) can also move real processes with the help of a destination RuntimeClass. Execution is restricted to isolated test fixtures. The host operator and [supervised ledger experiment](../native/README.md) have separate protocols and permissions.

The latest [speed trials](speed.md) on two dedicated EC2 workers completed 58 moves of 1 and 2 GiB Redis Pods and verified 720,701 writes. Across the tested settings, 53 moves stayed below 999 ms and 24 stayed below 500 ms. At the final 1 GiB settings, the gap between writes had a median of 484 ms and a worst case of 1,474 ms. Both final 2 GiB moves exceeded 500 ms. These results require the isolated pair profile and a relay.

Read about [plugin-driven lab requests](requests.md), the [first-write recovery protocol](publication.md), [architecture and compatibility matrix](architecture.md#compatibility-and-next-steps), [two-worker EC2 results](ec2.md), [local validation series](validation.md) and [controller and storage timings](local-native.md). The dedicated Debian pair exercised 216 committed moves through containerd, including 18 moves tracing back to applications that were Ready before the Kubernetes RuntimeClass existed.

For an existing standalone Redis Pod with local storage, see [two retained claims](local-import.md) and the opt-in [single binding with mutable placement](affinity.md). These paths have different API and worker requirements.

## Inspect an existing workload

Build the plugin with Go 1.25 or later. Use a trusted kubectl and kubeconfig. Review the current context before reading an inventory.

```sh
make kubernetes
export PATH="$PWD/bin:$PATH"
kubectl config current-context
kubectl cmotion check pod/postgres-0 --to worker-02
kubectl cmotion check deployment/api -n sales --to worker-02
kubectl cmotion move statefulset/postgres -n sales --to worker-02 --dry-run --include-volumes
kubectl cmotion plan pod/postgres-0 -n sales --to worker-02
kubectl cmotion plan deployment/api -n sales --to worker-02
kubectl cmotion plan statefulset/postgres -n sales --to worker-02 --snapshot-classes --audit-volumes
kubectl cmotion plan node/worker-01 -n sales --to worker-02
kubectl cmotion evacuate node/worker-01 --to worker-02 --all-namespaces --dry-run --audit-volumes
```

For `pod/`, `deployment/` and `statefulset/`, `check` and `move --dry-run` without a journal perform a read-only inspection by default. The optional [standalone admission preview](admission.md) adds a server-side dry run with Pod creation permission. An existing reservation can be compared using reads alone. For a Pod, controller or node, the optional [eviction preview](evictions.md) checks each eligible Pod against the live Eviction API without consuming its disruption budget. If you omit `-n`, the plugin uses [kubectl config view --minify](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_config/kubectl_config_view/) to read only the context name and namespace. It pins that context for the inventory and defaults an unset namespace to `default`. Explicit `--context` and `--kubeconfig` are honored. A plan still requires an explicit scope.

All three commands inspect referenced claims. Review [claim capacity and outstanding operations](claim-state.md) even when both API objects are Bound. In a native check or preview, `--include-volumes` also requests the cluster-wide PV alias audit, just like `--audit-volumes`. Neither flag grants a restore permit. `check` exits nonzero for reported blockers after writing the JSON. An API or argument error can also fail the command without a report. Use `plan` or `move --dry-run` to collect a report regardless of blockers.

A namespace flag gives a subset of the node. Use `--all-namespaces` for a whole-node inventory. The bare `evacuate worker-01` syntax still targets registered Docker workloads. Without the explicit [`--native-lab` request profile](requests.md), a native `node/` request requires `--dry-run` and live `move pod/` commands still require the supervised lab's journal and namespace.

The JSON fixes the observed subject, workers, controllers, Pod UIDs, matching Services and budgets, replica revisions, claim bindings and attachment state. It omits Pod manifests, environment values, credentials and CSI handles. A zero exit from a plan or preview means the inventory was read. A zero exit from a check also means the planner found no blockers in the visible data. **Every report has `executable: false`.** Inspect `requirements`, `blockers`, and the per-Pod and per-volume results. A successful list cannot reserve scheduler capacity, an eviction slot, a provider lease or an uninterrupted client path. Independent API reads can race a rollout. A missing object or denied API request can fail the entire inventory.

For a node plan, `evacuation.remaining` lists each unresolved Pod UID. The report separates verified DaemonSet members and finished Pods with intact identities and no pending cleanup. `inventoryClear` requires a cordoned, Ready, non-deleting worker, all namespaces and an empty remaining list.

Use [the whole-worker CRI inventory](node-runtime.md) with `--node-runtime-evidence FILE` for an independent source-side check against both containerd lists. It compares current attempts, flags unmatched runtime objects and withholds clearance while stopped records remain.

With both `--all-namespaces` and `--audit-volumes`, `inventoryClear` additionally requires no source VolumeAttachment and no Node volume status entries. Check `evacuation.storage.unmatchedObservations` for discrepancies, including residual disks after the last Pod disappears. Missing permissions or incomplete attachment lists fail the read. Without these flags the result covers only Pods. DaemonSets may still serve clients. Check mounts, backend ownership, out-of-band writers and any newly bound Pods before maintenance. No result grants permission to terminate an instance.

Use existing read credentials or grant only the following verbs as needed. The operator manifests do not grant these permissions.

| Scope | Verbs | Resources |
| --- | --- | --- |
| Selected namespace or all namespaces for node inventory | list | Pods, Services, policy/v1 PodDisruptionBudgets |
| Controller resolution | list | apps/v1 ReplicaSets and Deployments, StatefulSets or DaemonSets as needed |
| Worker compatibility | get | Nodes |
| Optional standalone admission or reservation comparison | get | Source Pod, `cmotion` RuntimeClass and any specified pending copy |
| `--audit-admission` only | create in namespace | Pods via server-side dry run |
| `--audit-evictions` only | create in the affected namespaces | `pods/eviction` via server-side dry run |
| Optional placement audit | list cluster-wide | Pods, Nodes and Namespaces |
| Optional Service route audit | list in scope | EndpointSlices |
| Claims | list in scope, get cluster-wide | PVCs, then the referenced PVs |
| CSI inspection | list | CSIDrivers, CSINodes and VolumeAttachments |
| Optional volume audit | list | PersistentVolumes for claim checks. Whole-node audits also list VolumeAttachments even on an empty node |
| Optional snapshot discovery | list | VolumeSnapshotClasses with `--snapshot-classes` or `--audit-snapshots` and CSI volumes |
| Optional snapshot audit | list in scope, get cluster-wide | VolumeSnapshots and only their selected VolumeSnapshotContents. Includes the PV alias audit |

CPU and memory figures are in cores and bytes. Read `capacity` as lower bounds from visible requests, including Pod overhead. The default namespaced inventory omits other tenants. With `--audit-placement`, resident CPU, memory and Pod slot estimates include the wider inventory. `driverCapacity` compares known incoming PVs, visible resident volumes and attachments against the [CSINode volume limit](https://kubernetes.io/docs/reference/kubernetes-api/storage/csi-node-v1/). The audit compares [driver and volume handle](https://kubernetes.io/docs/concepts/storage/volumes/#csi) pairs across PVs. Two distinct handles can still alias one backend directory. Provider verification remains necessary.

Each Pod's `containers` array reports ordinary containers, restartable sidecars and other init containers in spec order within each list. Status lookup uses container names. CPU and memory estimates include concurrent native sidecars, the peak during sequential init, Pod-level requests where supplied, and overhead. This follows the [Kubernetes v1.34 resource calculation](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/component-helpers/resource/helpers.go) for these fields. In-place resizing and scheduler-specific reservations can change actual requirements.

The Pod's `qosClass` is the status reported by Kubernetes, when available. The lab cross-checks the actual cgroup hierarchy and preserves the class in the runtime ticket and ownership ledger.

The planner reports each readiness probe's action type without commands, URLs or headers. `nodeFit` is a check of the selected workers, node selector, required node affinity and hard taints. `match` means these checks passed. `source-hostname` means a Pod on the experimental runtime still selects its current hostname and all other checks passed. The selector remains a blocker in the public plan. Only the lab journal can associate this pin with an earlier move. Without `--audit-placement`, `blocked` includes any Pod affinity or topology spread rule. With that option it also includes observed conflicts and unverified rules. Retained and terminal Pods have no fit result.

Kubernetes list permissions expose entire resources to the identity even when the output omits fields. Keep reports private. No Secret reads, Pod exec, status edits, scheduling, eviction, cordon or storage mutations are used by the planner.

`fileInputs` describes mounted ConfigMaps, Secrets, projected volumes and downward API files from Pod references alone. It identifies a projected service account token and counts mounts explicitly declared read-only. It omits referenced object names, key names, mount paths and contents. No ConfigMap reads are required by the plugin. Even a simple ConfigMap remains a blocker until a separate verifier checks the immutable object and actual mounted files.

Use [the placement audit](placement.md) with `--audit-placement` for cross-namespace Pod affinity, anti-affinity, explicit topology spread rules and all-namespace resident requests. This option requires cluster-wide list access to Pods, Nodes and Namespaces. A caller can still select a single Pod or controller.

Use [the Service route audit](routes.md) with `--audit-routes` for Pod, controller or whole-node EndpointSlice checks. It adds list access to `endpointslices.discovery.k8s.io` in the chosen scope. With all namespaces selected, even a residual endpoint for a retained DaemonSet prevents traffic clearance.

With `--audit-volumes` the plugin checks all PVs for matching handles and [overlapping local or NFS paths](mounts.md#declarations-that-share-a-directory). It compares inline hostPath and NFS mounts from Pods in the requested scope. This comparison cannot rule out other network names, bind mounts, external clients or unobserved namespaces.

Compare [Linux workers](workers.md) with `--worker-evidence FILE` for CPU, kernel, page size, security modules, cgroup controllers and the actual runc and CRIU binaries. Missing evidence leaves this optional check unperformed.

Compare [live CSI driver identities, topology and capabilities](csi.md) with `--csi-evidence FILE`. Optional controller observations cover snapshots, cloning and reported node publications. The optional [mounted filesystem check](csi.md#optional-statistics-for-a-mounted-filesystem) samples NodeGetVolumeStats on a publishing worker. No driver operation changes storage.

Compare [kubelet publications and CSI staging mounts](mounts.md) using `--mount-evidence FILE` or `--mount-evidence -`. This enables the PV alias audit. Each selected worker, including the destination, must supply one fresh observation. In a whole-node plan, even a residual stage after the last Pod disappears prevents clearance.

Inspect [CSI snapshots, restores and clones](snapshots.md) with `--audit-snapshots`. The planner compares the bidirectional binding, source driver and handle, class, retention, readiness, restore size, clone capacity and aliases. The result covers current metadata only.

For the standard AWS EBS CSI driver, [compare provider attachments](ebs.md) using `--ebs-evidence FILE` or `--ebs-evidence -`. The plugin checks a private AWS CLI DescribeVolumes response against both node identities, zones, PV aliases and the source attachment. The existing storage blockers remain. The comparison never accesses AWS.

### Compare with containerd on the source worker

The optional [Go CRI client](../cri) can inspect a running container without a runtime change, application hook or Pod exec. The separate [whole-Pod retirement check](retirement.md) also detects a restarted container under the same UID. Ordinary container inspection sends only four read RPC types over a local Unix socket. The binary has no daemon, checkpoint or migration command. Access to the socket can control the node. Keep that privilege with the worker administrator. Never mount the socket into a workload or expose it on the network.

Build for the correct Linux CPU. The separate module uses pinned CRI v1 and gRPC dependencies. Keep the accompanying notices with the binary.

```sh
make check-cri native-cri NATIVE_ARCH=arm64
kubectl -n sales get pod postgres-0 -o jsonpath='{.metadata.uid}{"\n"}{.spec.nodeName}{"\n"}{range .status.containerStatuses[*]}{.name}{" "}{.containerID}{"\n"}{end}'
```

On that worker use the full UID and container ID. Transfer only the trusted binary from `bin/native-cri/linux-arm64` and use your normal secure channel for returning the private result. The default socket is `/run/containerd/containerd.sock`. For K3s run the following from the directory containing the binary.

```sh
umask 077
./cmotion-cri inspect --socket /run/k3s/containerd/containerd.sock \
  --pod-uid "$POD_UID" --container-id "$CONTAINER_ID" > observation.json
```

For a larger inventory, concatenate one object per ordinary running container and native sidecar. Sidecar IDs are in `status.initContainerStatuses`. Omit retained DaemonSets and terminal Pods. Give the plugin a regular file or use `--cri-evidence -` for standard input. The client accepts a bare ID or a `containerd://` ID.

```sh
kubectl cmotion check pod/postgres-0 -n sales --to worker-02 --cri-evidence observation.json
kubectl cmotion plan deployment/web -n sales --to worker-02 --cri-evidence - < web.jsonl
```

A container's `cri` result is `match`, `conflict` or `missing`. Missing or conflicting evidence adds a blocker. Unknown, duplicate, out-of-scope or malformed records fail the read. A named RuntimeClass requires `get` on that `runtimeclasses.node.k8s.io` object. The plugin reports only the comparison. It cannot authenticate the supplied file or establish that its process is still running. A match clears no other blockers. The input limit is 4,096 records and 8 MiB.

The [existing controller and PVC experiment](controller-import.md) tracks a default-runc Deployment and a single StatefulSet ordinal through replacement and return. It needs the isolated NFS backend with an explicit access fence or the [staged guest disk](controller-import.md#import-a-staged-disk-on-independent-workers) with an independent attachment grant.

A [guarded restore](withdrawal.md) tests controller failure on both sides of permission to start a replacement. Only a worker-confirmed withdrawal and complete destination retirement permit a rollback after staging in this profile.

On the default `Always` path, [check the reserved address before eviction](withdrawal.md#verify-the-waiting-address-and-unchanged-service). This requires one IPv4 address and the same ClusterIP Service throughout. A second selector matching the pending Pod blocks the move.

For a single-process container on Linux, [`cmotion-cri inspect --audit-execution`](execution.md) also samples the init process twice. `compare-execution` checks a new task against that private source record. A matching process layout still needs application and ownership verification.

Add `--audit-oci` on both clients for a [stored OCI configuration audit](oci.md) of a running source. This compares the actual image request, cgroup driver, sandbox namespace layout, effective primary account and volume bindings without exporting the spec.

## Run the experiment

Use a trusted Docker engine on a dedicated disposable machine, Go 1.25+, kubectl, Python 3.11+, Bash, curl, shasum and outbound registry access. The companion checkout must include `tests/runtime` from the matching feature branch. Use a new absolute output path for each run.

```sh
make check native-runtime NATIVE_ARCH=arm64
CMOTION_SRC="$PWD" CSI=0 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-pid1
CMOTION_SRC="$PWD" CSI=0 PEERS=1 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-paired
CMOTION_SRC="$PWD" CSI=0 PEERS=all ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-all
CMOTION_SRC="$PWD" CSI=0 POLICY=1 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-policy
CMOTION_SRC="$PWD" CSI=0 TREE=1 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-tree
CMOTION_SRC="$PWD" CSI=0 LOCAL_PVC=1 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-local
CMOTION_SRC="$PWD" CSI=0 LOCAL_API=1 MOUNT_CONFIG=1 LOCAL_PVC=1 RESTORE_CRASH=1 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-config
CMOTION_SRC="$PWD" CSI=0 MIXED_QOS=1 LOCAL_PVC=1 RESTORE_CRASH=1 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-qos
CMOTION_SRC="$PWD" CSI=1 ACCESS_MODE=ReadWriteOncePod ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-csi
CMOTION_SRC="$PWD" CSI=1 PEERS=all ACCESS_MODE=ReadWriteOncePod ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-ordinal
CMOTION_SRC="$PWD" CSI=1 DYNAMIC=1 ACCESS_MODE=ReadWriteMany ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-shared
CMOTION_SRC="$PWD" CSI=1 DYNAMIC=1 ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-snapshot
```

The default storage test uses a static NFS CSI PV. Set `ACCESS_MODE=ReadWriteMany` to exercise a shared mode with the same one-client fence. The dynamic option installs additional CSI controllers and snapshot CRDs only inside the disposable cluster. The snapshot and clone checks run after migration with the writer retired. Set `ROUNDS=2` to repeat all outward moves and return evacuations. With `CSI=0 PEERS=1`, each controller has a [separately routed second replica](architecture.md#selecting-one-of-two-replicas) that must stay live during the handoff. Use `PEERS=all` to move both members in turn and evacuate six Pods. Run these tests one at a time.

With `CSI=1 PEERS=all`, each StatefulSet ordinal gets a [separate static CSI export](architecture.md#non-attaching-csi-exports). Each handoff must leave the peer's mount intact. Dynamic provisioning uses one ordinal. Neither configuration permits concurrent writers on one claim.

Use `NATIVE_ARCH=amd64` for an x86-64 cross-build. The runner builds for the Docker host automatically. It creates its own loopback kubeconfig, two privileged K3s containers and a private Docker network. The optional NFS servers serve only synthetic data. The runner deletes the cluster and its private checkpoint workspace on exit, including on test failure. It retains reports, events on failure and timings in the output directory. Keep encrypted local storage available for the temporary files.

Controller trials require the lab's [per-controller ServiceAccounts](architecture.md#controller-identity), unmodified webhook rules and the dedicated administrator kubeconfig for server-side previews. A failed identity check stops the transaction. An accepted eviction requires forward recovery or manual inspection. Never disable the webhook to unblock a pending Pod.

The privileged workers, test webhook and trusted checkpoint inputs have a node-level trust boundary. No user workloads, credentials or other tenants belong in the lab. The test servers accept plaintext private traffic. Do not expose them outside the isolated network. The test coordinator has administrator privileges through Docker and the ephemeral kubeconfig. The restored application has no service account token, extra capabilities or writable image layer. Do not install the adapter as a default runtime or copy the admission fixture into an existing cluster.

### Dedicated Debian workers

The matching companion branch contains `tests/runtime/pair/README.md`. Use its `prepare.py` and `qualify.py` only on fresh, isolated Debian 13 x86-64 machines with independent shutdown deadlines. It prepares and tests one pair and has no cloud provisioning code. Control-plane access and root rights belong to this test harness. No existing kubeconfig is needed.

The pair can import a stock Redis Pod (`PREEXISTING=1`), test running CRIU pre-dumps (`DIRTY_PAGES=1`), replicate complete acknowledged Redis writes on local volumes, or move existing controller members (`IMPORT_CONTROLLERS=1 PEERS=all MOUNT_CONFIG=1`). The [results](ec2.md) give the tested storage, placement, interruption and network limits. To check the exported results locally, run `python3 -B ../cMotion-testing/tests/runtime/aggregate.py --series ec2-native` from the application root.

### Crossing independent kernels

On an ARM64 host with QEMU, hardware virtualization, OpenSSH and cpio, the companion runner can boot a pair of [virtual machines](https://www.qemu.org/docs/master/system/arm/virt.html). Docker packages the guest filesystem and exports pinned images once per pair. Each guest gets a new 2 GiB sparse disk and 2,304 MiB RAM by default. Allow space for the builder cache, worker images and temporary reports. Use only a trusted dedicated lab.

```sh
CMOTION_SRC="$PWD" ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-memory
CMOTION_SRC="$PWD" ../cMotion-testing/tests/runtime/vm.sh --prepare /tmp/cmotion-vm-inputs
CMOTION_SRC="$PWD" VM_INPUTS=/tmp/cmotion-vm-inputs SYSTEMD_CGROUP=1 DIRECT_CRI=1 LOCAL_API=1 SERVICE_ISOLATION=1 RUNTIME_FIRST=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-systemd
CMOTION_SRC="$PWD" VM_INPUTS=/tmp/cmotion-vm-inputs SYSTEMD_CGROUP=1 DIRECT_CRI=1 LOCAL_API=1 MIXED_QOS=1 RESTORE_CRASH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-systemd-mixed
CMOTION_SRC="$PWD" LOCAL_API=1 ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-api
CMOTION_SRC="$PWD" LOCAL_API=1 SERVICE_ISOLATION=1 ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-selection
CMOTION_SRC="$PWD" LOCAL_API=1 SERVICE_ISOLATION=1 RUNTIME_FIRST=1 ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-release
CMOTION_SRC="$PWD" LOCAL_API=1 SERVICE_ISOLATION=1 RUNTIME_FIRST=1 RESTORE_CRASH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-release-recovery
CMOTION_SRC="$PWD" DIRECT_CRI=1 LOCAL_API=1 SERVICE_ISOLATION=1 RUNTIME_FIRST=1 RESTORE_CRASH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-cri
CMOTION_SRC="$PWD" DIRECT_CRI=1 LOCAL_API=1 CSI=0 GROUP=sidecar ../cMotion-testing/tests/runtime/local.sh /tmp/cmotion-cri-sidecar
CMOTION_SRC="$PWD" EVENTED=1 ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-events
CMOTION_SRC="$PWD" MIXED_QOS=1 TREE=1 ATTACH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-qos
CMOTION_SRC="$PWD" LOCAL_PVC=1 ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-local
CMOTION_SRC="$PWD" PEERS=1 LOCAL_PVC=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-paired
CMOTION_SRC="$PWD" PEERS=1 LOCAL_PVC=1 POLICY=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-policy
CMOTION_SRC="$PWD" PEERS=all RESTORE_CRASH=1 LOCAL_PVC=1 POLICY=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-all
CMOTION_SRC="$PWD" ATTACH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-disk
CMOTION_SRC="$PWD" ATTACH=1 AUDIT_MOUNTS=1 CSI_STAGE=1 ACCESS_MODE=ReadWriteOncePod ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-stage
CMOTION_SRC="$PWD" LOCAL_API=1 MOUNT_CONFIG=1 ATTACH=1 ACCESS_MODE=ReadWriteOncePod RESTORE_CRASH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-config
CMOTION_SRC="$PWD" TREE=1 ATTACH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-tree
CMOTION_SRC="$PWD" POSTGRES=1 ATTACH=1 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-sql
CMOTION_SRC="$PWD" POSTGRES=1 LOCAL_PVC=1 ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-sql-local
CMOTION_SRC="$PWD" POSTGRES=1 ATTACH=1 ACCESS_MODE=ReadWriteOncePod ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-sql-rwop
CMOTION_SRC="$PWD" ATTACH=1 ACCESS_MODE=ReadWriteOncePod ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-disk-rwop
CMOTION_SRC="$PWD" DIRECT=1 ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-socket
CMOTION_SRC="$PWD" DIRECT=service ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-service
CMOTION_SRC="$PWD" GROUP=regular ROUNDS=2 ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-regular
CMOTION_SRC="$PWD" GROUP=sidecar ../cMotion-testing/tests/runtime/vm.sh /tmp/cmotion-vm-sidecar
```

The optional [systemd driver](architecture.md#pod-resource-classes) is experimental. Both guest workers must use the same driver. The `--prepare` step creates a private input directory with checked boot files and image archives. Never boot inputs from an untrusted directory. For repeated trials use the compact instructions in `tests/runtime/README.md` on the corresponding checkout. The optional `VM_MIN_FREE_MIB` stops the test on low host disk space. This is a best-effort runtime cutoff. Allow additional room for builder cache, the temporary images and host swap.

Use `LOCAL_API=1` in either runner for [phase measurements](validation.md#where-the-application-waits). The test opens a temporary [kubectl proxy](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_proxy/) Unix socket in its private workspace. Only the fixture's Pod, Service and EndpointSlice paths are accepted. This reuses kubectl's authenticated transport and combines several checks in one exec. The driver still requires the original UID, resource and selector preconditions. An uncertain response stops the transaction.

The [attached disk validation](disk-stage.md) includes existing controllers, whole-node evacuation, Pod-specific publication, grant recovery and PostgreSQL. It lists unsuccessful attempts alongside the measured holds and prerequisites.

With `ATTACH=1`, the runner builds a separate test-only Go module and loads two digest-pinned upstream CSI sidecars. It creates a 128 MiB data disk with one ext4 filesystem. The [provider and journal checks](architecture.md#attachment-and-release) require verified release before the second guest gets access. This option is incompatible with peer, local PV and NFS tests. Use `AUDIT_MOUNTS=1 AUDIT_CSI=1` to check both driver sockets and kernel paths. Add `CSI_STAGE=1` to exercise [staged publication and release](csi.md#staging-and-release-in-the-vm-lab).

Use `LOCAL_API=1 SERVICE_ISOLATION=1` on the default memory fixtures to exercise [Service selector isolation](architecture.md#using-a-dedicated-service-to-isolate-a-replacement). A staged standalone Pod can be Ready before it is allowed to serve. Confirm its UID and address appear in no EndpointSlice until commit. This option assumes no direct Pod IP clients or other routing path.

Add `RUNTIME_FIRST=1` to bind the final transfer to the waiting container and verify it in parallel with kubelet readiness. The option applies only to the two isolated standalone Pods. It requires a single-use release receipt. If interrupted, inspect the existing task and receipt. Never replay the release. The read-only route probe can retry before traffic resumes. The client still stops on an ambiguous write.

Use `DIRECT_CRI=1` in either runner to build the optional Go client in the application checkout. This requires access to the pinned Go modules at build time. The worker matches the sandbox and running task to the OCI bundle and kernel. The plugin also compares each source receipt to a separate API read before Preparing. A new trial must use the same observation mode throughout. The guest runner checks the standard CoreDNS container and exercises a wrong Pod UID and a stale start time. No migration is attempted on CoreDNS.

Use `MOUNT_CONFIG=1` to exercise [read-only ConfigMap directories](architecture.md#immutable-configuration-files) with Redis. This excludes group, tree, PostgreSQL and direct socket trials. The private controller reads only the specific synthetic configuration objects. A replaced object, altered link or digest mismatch stops the test even if the application reports the same setting.

Use the [socket tests](architecture.md#preserving-one-redis-connection) on their own. Both use one additional Redis connection and a secondary guest-only address. The Service variant creates an in-cluster observer, a dedicated ClusterIP, an EndpointSlice and a temporary NAT exception for one connection. It also submits a real write while the old and new endpoints are fenced. Connections to arbitrary Pod IPs and ordinary selector-backed Services remain outside this experiment.

Use `GROUP=regular` or `GROUP=sidecar` by itself to exercise [two processes in one Pod](architecture.md#two-running-containers-in-one-pod). Both modes add a second independent write stream to the Memcached Pod and exercise controller failures at the frozen and commit boundaries.

The optional [topology fixture](placement.md#validation) uses `POLICY=topology CSI=0` with one replica and no local storage.

Use `POLICY=1` to exercise [TCP readiness and scheduling rules](architecture.md#preserving-readiness-and-placement). It is incompatible with the direct connection and multiple-container exercises. The runner changes only its disposable cluster. It needs permission to reject new SYN packets in the private Pod network namespace during capture.

Use `MIXED_QOS=1` to test Guaranteed and BestEffort Pods in the same evacuation, without `DIRECT`, `GROUP` or `POLICY`. The default is Burstable. The optional `EVENTED=1` comparison enables the alpha EventedPLEG feature on both new guests. It checks event stream health. The [measurements](validation.md#kubelet-event-stream-comparison) favor normal polling on this setup.

Use Go 1.26 or later for the optional [process tree](architecture.md#multiple-processes-in-one-container) trial. `TREE=1` keeps a shell as PID 1 and runs the unmodified Redis server as a child. The adapter refuses tree observation on an older toolchain or a non-Linux runtime. Check pidfd support, process states, cgroup v2 membership and executable digests if this trial is refused.

Use Go 1.26 or later and `POSTGRES=1 ATTACH=1` for the [PostgreSQL session](architecture.md#postgresql-session-on-a-statefulset) test. It initializes a disposable database and keeps one SQL session open across both changes of owner. The test uses trust authentication on the private link. Never supply an existing data directory or expose the Service outside the two guests.

Use `POSTGRES=1 LOCAL_PVC=1` to run the database in a standalone Pod and [replicate its files](architecture.md#replicating-a-postgresql-data-directory) between separate local volumes. The test must also pass an offline page checksum scan after the last migration. Both database variants are restricted to this disposable fixture.

For [interrupted local renames](architecture.md#interrupted-local-renames), use `LOCAL_PVC=1` with `LOCAL_CRASH=before-retire`, `after-retire`, `before-publish` or `after-publish`. The default `released` interrupts at a known point between operations. The companion command `CMOTION_SRC=../C4-Migrate make test-local-recovery` exercises all five boundaries using private directories, actual Go binaries and synthetic Kubernetes observations.

Only the private VM runner may initialize its new guest disks. Never invoke `vm-init` directly. The wrapper launches both machines, checks their distinct boot IDs and tears them down on exit. The two VMs share host hardware. Testing different CPUs, independent physical networks and storage-provider partitions remains necessary.

The application build creates `bin/native-runtime/kubectl-cmotion`, `cmotion-decision` and Linux binaries for the runtime, admission, replication and mount inspection experiments. The runner builds its own matching copies. It installs only the additional runtime handler and leaves the normal runc handler available. No manual changes to Docker Desktop, a workstation kubeconfig or an existing K3s server are required.

Read the [design and compatibility matrix](architecture.md) and [validation report](validation.md) for the exact scope.

## Troubleshooting

| Observation | Action |
| --- | --- |
| The CRI client fails | Check local access to the selected socket, full current UID and ID, containerd CRI v1, runc v2 task metadata, digest, ready sandbox and container stats. Only a Created container can use the brief `--wait-start` wait |
| The comparison conflicts | Re-read the Pod, container ID, current IP, RuntimeClass handler, image digest, restart count, start time and Node runtime version. Never reuse a file after a restart or replacement |
| The plan cannot list a resource | Check the verb, API group, namespace and context. Omit snapshot discovery on a cluster without the snapshot CRDs |
| The runtime cannot create the workload | Check the K3s containerd v3 template, actual bundle directory, shim arguments, digest pin, OCI fingerprint, reservation and Pod UID. A rejected create consumes its ticket |
| Established connection refused or reset | Check both guest CIDRs, the reserved address and route, CRI sandbox identity and the client port. In Service mode compare the observer's address to the peer in Redis. End the trial on any reset. A redial cannot establish continuity |
| CRIU reports a tar or network restore error | Run `/opt/cmotion/cmotion-runc cmotion-check-tools` on each dedicated test worker. Require CRIU, GNU tar and both `iptables-restore` and `ip6tables-restore`. The K3s image keeps the network helpers in `/bin/aux`. The adapter checks this location after system binaries. The local runner saves bounded CRIU errors privately on failure |
| A worker rejects tracking dirty pages | The test sends verified blocks from complete dumps. Do not claim kernel pre-dump support from a successful full checkpoint |
| The CSI Pod cannot propagate mounts | Verify the disposable worker's private kubelet mount is shared. Do not change the workstation mount table |
| The virtual disk remains detached or a CSI RPC stalls | Inspect the exact attachment UID, worker registration, permitted owner, driver logs, guest mount tables and hypervisor state. Never replay an unknown hot-unplug or force attachment |
| Restore cannot reopen a file | Compare the mount, client ACL, export identity mapping, file owner, write access, checksum and offset. Never open both workers for concurrent writes |
| Database tree or file evidence differs | Check for outstanding SQL clients, changes in process membership and extra image volumes. The only writable data mount must be the verified ordinal PVC at `/var/lib/postgresql/data`. Do not initialize a second database or bypass the hash check |
| The first response was lost | Check the [publication recovery boundaries](publication.md). A missing relay, mismatched receipt or unanswered backend write cannot be retried safely |
| A budget denies eviction | Keep the original writer fenced until the source UID, absence of a serving candidate and unchanged data are verified. Never use force deletion |
| The controller lost a response | Treat the result as unknown. A repeat of the last API call may create a second owner. Use the recorded decision and the proven recovery boundaries only |
