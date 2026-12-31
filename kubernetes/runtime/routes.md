# Audit Service routes before a native move

The optional `--audit-routes` flag checks agreement between the Pod and Service lists and a separate [discovery.k8s.io/v1 EndpointSlice](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/) list. It requires list permission for EndpointSlices in the same scope. It does not require Pod exec, privileged sockets or any write access. No new permission is granted to the installed operator.

```sh
kubectl cmotion check pod/cache -n shop --to worker-02 --audit-routes
kubectl cmotion move deployment/web -n shop --to worker-02 --dry-run --audit-routes
kubectl cmotion plan statefulset/db -n shop --to worker-02 --audit-routes --audit-volumes
kubectl cmotion evacuate node/worker-01 --to worker-02 --all-namespaces --dry-run --audit-routes --audit-volumes
```

A plan or preview can succeed while reporting blockers. A check with blockers prints the report and returns a nonzero status. A denied, missing or incomplete list fails inspection. Every report remains read-only with `executable: false`.

## Read a Pod's routes

Check `routesAudited`, then the selected Pod's `routes.services` and `routes.additionalServices`. The additional count includes distinct namespace and Service label pairs outside the selector set that reference the Pod UID or any of its IPs. This can expose manual routes, stale selectors and orphan slices. A namespace-scoped plan cannot see other namespaces. A Pod with no matching selector Service needs a separately qualified traffic path.

The supported comparison is intentionally strict.

- A regular or headless ClusterIP Service must have a live identity and a stable selector. External addresses, client affinity, local routing policy, traffic distribution, endpoint hints and publishing unready addresses require separate handling.
- For each IP family, every selected, nonterminal Pod must be Running and Ready. Every endpoint must have the observed Pod name, namespace, UID, node and address. Require explicit ready and serving conditions and an explicit false terminating condition. The audit checks controller ownership and the [standard manager label](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/#management).
- Compare each TCP port with the [v1.34 controller's target-port rules](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/endpointslice/utils.go). A name must resolve unambiguously on a regular container or a restartable init container. UDP and SCTP are outside the comparison.
- The controller can report the same endpoint in multiple slices. An exact match counts once toward `readyPods`. Any conflicting record blocks the route even if all other records match. Examine `blockers` as well as the counts.
- `membership` hashes the sorted list of selected Pod UIDs. `configuration` hashes the Service fields inspected by this client. These allow comparisons without recording addresses, port mappings or the entire peer list. They cannot authenticate the observations.

## Check a whole node

With `--all-namespaces`, a node audit also inspects endpoint references after the last Pod disappears. `evacuation.routes` counts entries associated with the source by node name, Pod UID, observed Pod IP, Node InternalIP or ExternalIP, or advertised Pod CIDR. Repeated entries count individually here. Unready and terminating entries also count. A stale reference or an invalid worker network record prevents clearance. Even a validated DaemonSet can still serve traffic, so any observed source entry keeps `inventoryClear` false with this option.

A CNI may not use the Node's advertised ranges. `podAddressRanges` reports how many ranges were available for comparison. A missing node name, a deleted UID and an IP outside all known source ranges can leave an orphan unattributed. The API cannot reveal every direct connection, cached DNS result, external load balancer, proxy table or mesh route. A stable API observation still requires real traffic fencing, connection accounting and an application identity probe. Never retire a worker on this report alone.

## Journal and evacuation experiment

With `AUDIT_ROUTES=1` the isolated runner asks for this audit before pre-copy and again after each successful retirement or rollback. The Go [decision tool](../cmd/cmotion-decision/routes.go) requires a dedicated Service for each writer, a pool for paired replicas and a headless Service for a StatefulSet. The names, UIDs and configuration digests must persist. A membership change must replace exactly the moving UID while preserving the other member, if any. A rollback requires the original members. This path is limited to the IPv4 fixtures with selector-managed traffic.

A fresh whole-node inventory must identify the exact pending owners and their audited Services at every queue boundary. Only a separately committed owner in the same controller and pool can change a peer UID. A crash after the first queue update requires a fresh comparison of the committed owner's routes before recovery continues. A new audit cannot be silently removed midway. Old trial records without these observations remain readable and do not count as audited moves.

The residual-endpoint test uses an isolated unready slice for a nonexistent Service after the last Pod has left. Its presence must block both inventory clearance and the journal decision. The driver removes only its test object with an exact UID precondition and requests a second inventory. Test implementation and unit checks alone do not count as a live route-audited run.

## Verify each Service selector change in a guarded move

The isolated `SERVICE_SCOPE=1` exercise adds four [independent observations](../internal/plan/handoff.go) to the [live standalone reservation](admission.md#prepare-the-actual-standalone-pod). Go reads an unpaginated namespace inventory of Pods, Services and EndpointSlices on a private pipe and returns only a versioned observation. It requires one dedicated IPv4 ClusterIP, one publication per Pod, TCP port agreement, no competing selector and no reference by UID or address from another Service. It checks container IDs, names, nodes, effective labels, image digests, readiness and start times against the pinned CRI tasks. The only permitted label change is the controller's temporary route label.

The [Kubernetes v1.34.1 EndpointSlice controller](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/endpointslice/utils.go#L34-L50) derives serving from Pod readiness. [Terminating endpoints and publishNotReadyAddresses](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/#conditions) can change how clients interpret readiness. This exercise refuses both. It also waits for one unambiguous set of endpoints during reconciliation.

| Observation | Selector and endpoints | Next permitted action |
| --- | --- | --- |
| `select` | Original Service version and configuration, original source Ready, gated candidate present and unready | Narrow the selector to the transaction label with tests on Service UID, resource version and original selector |
| `held` | Only the candidate selected, no ready or serving endpoint | Publish the verified condition on the exact replacement |
| `serving` | Same narrowed Service version, only the replacement Ready and serving | Release the held writer after the normal ClusterIP identity probe |
| `retired` | Same narrowed Service version and endpoint, source absent from the API, confirmed retired in the original worker's CRI and cgroups | Restore the original selector with version preconditions and remove the temporary label |

The [journal](../cmd/cmotion-decision/switch.go) checks the observations across activation and retirement. The normal final route audit then verifies the original Service configuration, new UID membership and removal of the temporary route. Only reads may repeat as EndpointSlices settle. An ambiguous patch result or changed Service requires investigation. The lab assumes a single controller, an independent held writer and no unobserved traffic. Namespace inventories are separate reads. They cannot exclude a subsequent edit, direct IP connection, external proxy or client cache.

### Reproduce the Service checks

In the trusted companion checkout follow the [local lab prerequisites](https://github.com/Blueteam-au/cMotion-testing/tree/main/tests/runtime) and use both matching `feat/native-workload-migration` branches. Set `CMOTION_SRC` to the application checkout and choose a fresh private output location.

```sh
out="$(mktemp -d)/trial"
CSI=0 LOCAL_API=1 DIRECT_CRI=1 AUDIT_OCI=1 AUDIT_ROUTES=1 RESTORE_CRASH=1 \
    PREEXISTING=1 AUDIT_ADMISSION=1 EXEC_LAYOUT=1 HTTP_COUNTER=1 GUARDED_RESTORE=1 \
    LIVE_TEMPLATE=1 SERVICE_SCOPE=1 ROUNDS=2 tests/runtime/local.sh "$out"
python3 -B tests/runtime/report.py "$out"
```

The one- and two-round local runs on 30 December 2026 verified six HTTP moves with 14,954 writes over three round trips including the withdrawal exercises. In both outbound recovery tests, a second real Service selected the gated candidate. Activation stopped while it was present. The negative control and recheck took 473.0 and 482.8 ms inside the holds. The six commits had a median application hold of 4,488.35 ms, a maximum observed gap of 4,943.612 ms and a maximum request latency of 4,923.135 ms. None reached one second. Both trials shared a kernel. The writer used the lab relay. This provides no evidence for general client sockets or third-party CNIs.

If the ledger cannot advance, check `liveService` on the private journal, then compare the Service UID and version, its selector and each EndpointSlice owner, address, Pod UID and condition. Keep the writer held on an uncertain switch. Never open the readiness gate manually or assume an absent endpoint means the old process is gone.

The [subsequent HTTP publication trials](publication.md#measured-http-recovery) exercised both sides of the selector change, readiness update and writer release. Recovery requires the original process, exact Service revision and complete endpoint membership before proceeding.
