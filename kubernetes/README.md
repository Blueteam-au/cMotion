# cMotion for Kubernetes

Use `kubectl` to move an existing cMotion service or Compose project between Linux hosts before maintenance. This is an **alpha integration** for a trusted team. The workload stays on cMotion's managed Docker hosts. The operator never schedules or evicts Pods, attaches PVCs, or takes over a Deployment or StatefulSet.

See the [live EC2 results](validation.md) for measured holds, client continuity, refusals and recovery tests.

```text
kubectl cmotion  →  Migration in one namespace  ←  cmotion-operator on host a
                           ↑ status                       ↓ local CLI
                                             cMotion controller + journal
                                                     ↙           ↘ SSH
                                               worker a       worker b

Clients  →  stable handoff proxy  →  current owner
```

A `MotionWorkload` registers a name and permitted host set. A `Migration` requests one check or one move. Kubernetes holds requests and results. The controller retains its exclusive lock, [ownership decision](../docs/design.md#durable-decision), SSH credentials, checkpoints and managed volumes. Once the controller starts a move, it can finish without the Kubernetes API.

## Native Kubernetes experiments

Use the [native planner](runtime/README.md) to inspect Pods, Deployments, StatefulSets, PVCs and the workloads on a node. Run `kubectl cmotion check pod/postgres-0 --to worker-02` to check the current namespace or `kubectl cmotion move statefulset/postgres -n sales --to worker-02 --include-volumes --dry-run` to inspect the claims too. Both examples are read-only. An optional [admission preview](runtime/admission.md) uses server-side dry run and requires Pod creation rights. Comparing an existing pending reservation needs only read access. A check prints JSON and exits nonzero if the planner finds blockers. For example, `kubectl cmotion evacuate node/worker-01 --to worker-02 --all-namespaces --dry-run --audit-volumes` checks the Pod inventory and reports remaining attachments. The `node/` prefix distinguishes it from a cMotion host. The plugin refuses live native evacuation outside the isolated experiment. The [runtime design](runtime/architecture.md) explains how the new experiment restores PID 1, handles admission and enforces storage ownership. The [optional worker client](runtime/README.md#compare-with-containerd-on-the-source-worker) compares containerd observations with the Kubernetes inventory using `--cri-evidence`. Add [`--audit-oci`](runtime/oci.md) to check the stored runtime configuration.

For the disposable runtime profile only, [NativeMigration requests](runtime/requests.md) bind the plugin to a single journal, with separate submission and status roles. This opt-in CRD and the experimental controller are excluded from the normal installer.

The [two-worker validation report](runtime/ec2.md) covers stock runc Pods that were Ready before installation of the RuntimeClass, serial controller evacuation, local PV replication, NFS CSI access modes and one established Service flow. These tests require a separately configured containerd handler and a sealed network. The existing operator and its Migration resources continue to target registered Docker workloads.

The [native lab](native/README.md) uses the plugin's explicit `pod/NAME` syntax with its own journal, a fixed isolated namespace and a supervisor image. It does not use these operator permissions or host registrations. Read the [compatibility matrix](native/architecture.md) and [separate test report](native/validation.md) before running it.

## Install

Start with an isolated [working pair](../docs/linux.md). Both hosts must be online, the app must already be managed and the [traffic hook](../docs/operations.md#handoff-contract) must control all incoming writes. This guide assumes the existing `demo` service on `a`, a destination `b`, and a single controller on `a`.

### 1. Build and distribute

From the cMotion checkout, with Go 1.25+ and Make, build the plugin for your workstation and the host executables for Linux amd64.

```sh
make check kubernetes kubernetes-linux
install -m 755 bin/kubectl-cmotion /usr/local/bin/
kubectl cmotion --help
```

Install the exact same `bin/cmotion-linux` as `/usr/local/bin/cmotion` on **both** hosts along with the license and notice. The operator needs the new guarded request flags and receipt command. Install `bin/cmotion-operator-linux` as `/usr/local/bin/cmotion-operator` only on the controller. Give both hosts' executables root ownership and mode 0755. For a Linux amd64 workstation you can also install `bin/kubectl-cmotion-linux` as `kubectl-cmotion`.

Use a compatible `kubectl` on the controller and workstation. The operator uses it for authentication, discovery and status updates. The manifests use CRD validation rules and the status subresource. We exercised the API on Kubernetes 1.34.1 and moved live services with K3s v1.37.4+k3s1 and kubectl 1.37.4.

### 2. Set up the namespace and permissions

Review [install.yaml](deploy/install.yaml). As a cluster administrator, check the intended context, install the two cluster-wide resource definitions and create the namespace and two namespaced Roles.

```sh
kubectl config current-context
kubectl apply -f kubernetes/deploy/install.yaml
kubectl wait --for=condition=Established --timeout=60s \
  crd/motionworkloads.cmotion.blueteam.au crd/migrations.cmotion.blueteam.au
```

No identities are bound by default. Substitute real, distinct identities from your cluster's authentication provider in these examples.

```sh
kubectl -n cmotion-system create rolebinding cmotion-controller \
  --role=cmotion-operator --user=cmotion-controller
kubectl -n cmotion-system create rolebinding cmotion-maintainers \
  --role=cmotion-requester --group=cmotion-maintainers
```

| Role | Authority |
| --- | --- |
| Administrator | Register workloads and permitted hosts, control membership, archive and delete finished requests |
| `cmotion-operator` | List and read registrations and requests, patch only their status subresources |
| `cmotion-requester` | Read both resources and create check and move requests for **any registered workload in this namespace** |

Treat permission to create requests as permission to interrupt service. Reserve writes to registrations and status for trusted identities. Check for broader permissions from other bindings. Use one controller per namespace and a dedicated namespace per trust boundary.

Place the operator identity's dedicated, TLS-verifying kubeconfig at `/etc/c4-migrate/operator.kubeconfig` on the controller. Restrict it to root with mode 0600. Keep the kubeconfig, any credential providers, `kubectl`, cMotion and the hook under root control. The operator runs as root to invoke the existing local controller. It never listens for inbound requests. Do not put Docker sockets, host SSH keys or checkpoints in Kubernetes.

### 3. Register the service and start the operator

The [registration example](examples/demo.yaml) refers to `demo` in the host config. Adjust its name and nodes for your pair. Use one registration for an entire Compose project. Registration does not create, import or start an application.

```sh
kubectl apply -f kubernetes/examples/demo.yaml
```

On the controller, confirm `cmotion health demo`. Review [the systemd unit](examples/cmotion-operator.service), set its explicit `--workloads` allowlist (for example `demo,catalog`) and use the same runtime environment as the existing controller. From the checkout on that host, or after copying the unit there, install and start it.

```sh
install -m 644 kubernetes/examples/cmotion-operator.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now cmotion-operator
journalctl -u cmotion-operator -n 30
```

The operator polls every five seconds. It can also run in the foreground. `--once` runs a reconciliation pass that **can execute a pending move**. It is not a preview. The local allowlist and the registration must both permit a workload. The current source and requested target must appear in `spec.nodes`.

## Use the plugin

Run these on the workstation. The plugin defaults to `cmotion-system`. Pass `-n`, `--context` and `--kubeconfig` after the workload name when needed.

```sh
kubectl get motionworkloads -n cmotion-system -o wide
kubectl cmotion check demo --to b --profile balanced --max-pause-ms 750
kubectl cmotion move demo --to b --profile balanced --max-pause-ms 750 --dry-run
kubectl cmotion move demo --to b --profile balanced --max-pause-ms 750
kubectl get migrations -n cmotion-system -o wide
```

- `Owned` reports journal ownership. Use `check` to validate both hosts. A successful check leaves the application serving on its source. For a move, the operator marks the registration `Busy` before launching cMotion. The controller repeats its checks and measures convergence before holding traffic.
- `--dry-run` reads registrations and prints the proposed JSON without submitting it. The preview includes the namespace and observed owner generation. To review and submit one saved request, use `kubectl create -n cmotion-system -f request.json`. Creating the same manifest again is a **new** request. Avoid GitOps rules that recreate one-shot resources.
- With exactly two permitted nodes the plugin can infer the other host. Use `--to` for larger sets. Use the same `--profile` and `--max-pause-ms` on checks and moves. A check can reject an impossible budget before copying. Convergence is measured during the move. Actual holds can exceed the estimate. `pauseMs` comes from the controller's `holdToActivate` timing, which can include recovery. It does not measure the client response gap.
- Checks and moves wait by default. `--wait=false` returns the request name immediately. `--timeout` limits client waiting, default 35 minutes. Stopping the client or deleting a request cannot cancel an accepted host operation.
- Watch `kubectl get migrations -n cmotion-system -w`. During a move, the operator samples the local journal every five seconds. Fast phases can pass between samples. Use `kubectl get migrations.cmotion.blueteam.au` if the short resource name is ambiguous.

### Read the result

`PASSES` and `ESTIMATE-MS` describe the latest observed pre-copy pass. `PAUSE-MS` stays empty until cMotion reports an actual hold. `BUDGET` reports how that hold compared with the effective controller policy. The wide view adds the pause limit, residual transfer estimate and target, guard phase and transaction ID.

```text
Committed, hold 1039 ms, over-limit (limit 999 ms)
```

In this example the destination owns the workload. Investigate the overrun before setting a service objective. **Do not retry a committed move because of an overrun.** The admission check limits the estimate. Client response gaps also include application, network and proxy delays.

`PauseBudgetUnavailable` means the host rejected the pause policy before pre-copy. Check the requested limit, the configured reserves for draining and restoring, and the previous move's measured hold. For a return move, cMotion can reserve more time based on the last successful crossing of the same pair. That sample ages out after ten minutes. Leave the source serving and run a fresh check after addressing the cause.

For `PreCopyStalled`, compare **both** admission checks in the wide view. `DELTA-MS` must fit `TARGET-MS` and `ESTIMATE-MS` must fit `LIMIT-MS`. For example, a 70 ms residual transfer misses a 50 ms target even when the estimated total pause is 575 ms against a 999 ms ceiling.

### Evacuate registered services

```sh
kubectl cmotion evacuate a --to b --dry-run
kubectl cmotion evacuate a --to b
```

The plugin takes a snapshot, checks **every selected workload first** with the requested profile and pause limit, then requests one move at a time in name order. It stops on the first failure and verifies final registered owners after a successful batch. The client must keep running to submit the rest of the batch.

If a check fails, the batch submits no moves. If a later move fails, earlier commits stand. For example, withdrawing permission to move `demo` during a [live evacuation](validation.md) produced this summary.

```text
Evacuation stopped at demo. Confirmed 1 of 5 moves. Check current owners before resuming.
```

Check `kubectl get cmw,cmm -n cmotion-system` and resolve any outstanding operation on the controller. Once the cause is fixed, rerun the preview. A fresh plan selects only workloads still owned by the source.

This covers registered services only. Check unregistered services with `cmotion status` and follow your separate Kubernetes maintenance procedure. The command neither cordons nor drains a Node. The controller and proxy must remain available even after their local applications move.

### Let Pods reach the stable endpoint

If cluster clients can reach the proxy, a [Service without selectors](https://kubernetes.io/docs/concepts/services-networking/service/#services-without-selectors) and an EndpointSlice can give it cluster DNS. Edit [proxy-service.yaml](examples/proxy-service.yaml) for the stable proxy address and port before applying it. Clients can use `http://demo.cmotion-system.svc` in the example. Keep the EndpointSlice fixed during moves. Directing clients straight to either backend would bypass request queuing and draining.

### Verify the lab from a Pod

The optional [verification Job](examples/verify-demo.yaml) understands the [demo ledger and HAProxy fixture](https://github.com/Blueteam-au/cMotion-testing/tree/main/tests/live). As a lab administrator, apply your edited Service manifest, start the Job and follow its logs in one terminal. The requester Role does not grant permission to run Pods.

```sh
kubectl apply -f kubernetes/examples/proxy-service.yaml
job=$(kubectl create -f kubernetes/examples/verify-demo.yaml -o name)
kubectl -n cmotion-system logs -f --pod-running-timeout=90s "$job"
kubectl -n cmotion-system wait --for=condition=complete --timeout=30s "$job"
```

Once the log says `Ready on a`, run `kubectl cmotion move demo --to b` in another terminal. Reverse the destination if the service starts on `b`. The Job polls `/state` over one connection, checks the process identity, sequence and file offset, and reports the backend change and longest response gap. It sends no writes and uses no API token. A closed connection, invalid state or no verified switch within five minutes fails the Job. Use your own application-level checks for other services.

### Test the installed API without a host pair

The optional Go integration test exercises the installed CRDs with a real `kubectl`. It creates and deletes a temporary namespace. It submits synthetic checks and moves, checks immutability and stale resource versions, and verifies that the pause limits and status fields survive a round trip. Use a **disposable cluster** with the CRDs installed and a dedicated kubeconfig with namespace and test resource administration rights. No operator or workload is needed.

```sh
CMOTION_TEST_KUBECONFIG=/absolute/path/to/lab.kubeconfig \
  go test -count=1 -tags=integration -run '^TestInstalledAPI$' ./kubernetes/internal/kube
```

## If a move is interrupted

Every request names the source and its exact ownership generation. The operator rejects requests more than ten minutes old at admission. Keep clocks synchronized. It claims a request by testing its Kubernetes UID and resource version in one status patch. Before a move it also tests the admitted registration's UID and resource version when marking it busy. The controller rechecks the owner under its lock. Only one operation can own the pair.

| Phase | Meaning and action |
| --- | --- |
| Empty | Waiting for the operator or a free controller. Check the service logs. |
| `Running` | The operator claimed this request. Use `cmotion status` on the controller for live progress. |
| `Succeeded` | The check passed or the matching move committed. |
| `Failed` | Inspect the reason and local logs. `OwnerChanged` means the snapshot is stale. `RegistrationNotConfirmed` stops launch when the registration changed or its update could not be confirmed. `PreCopyStalled` means the passes stopped converging or ran out of time or rounds. `RolledBack` means cMotion recorded rollback. `ColdRecovery` means memory continuity was lost. |
| `RecoveryRequired` | A matching transaction remains active. For `GuardArmed`, the plugin waits up to three minutes for the [host recovery guard](../docs/operations.md#controller-recovery-guard), subject to the client timeout. Check the local journal and follow [incident recovery](../docs/operations.md#incident-recovery) if necessary. |
| `Unknown` | The operator cannot verify the outcome. Check the original receipt and the controller journal before submitting a new request. |

The operator never replays a claimed move or requests cold recovery. On restart it matches the transaction ID derived from the Kubernetes UID against the active job, last result or `cmotion receipt ID`. An interrupted check has no durable receipt. Keep receipts available and retain the Kubernetes object until resolved. The controller journal decides ownership even if the API is unreachable.

To uninstall, finish or resolve all active requests first, stop and disable the systemd service, then archive request history and remove bindings and resources you installed. Removing a CRD deletes its instances across namespaces. Removing a registration leaves the host workload running.
