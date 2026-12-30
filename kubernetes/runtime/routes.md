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
