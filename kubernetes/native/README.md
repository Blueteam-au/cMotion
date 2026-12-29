# Native Kubernetes live migration lab

This experiment moves a running **synthetic Go ledger** between two Kubernetes-managed Pods. The ledger is the single child of a purpose-built supervisor. CRIU preserves its memory and open file offset. The receiving kubelet creates a new Pod with a different UID, sandbox, IP and supervisor. No containerd patch is required. See the [design and compatibility matrix](architecture.md) and [measurements](validation.md).

Use a **disposable, isolated cluster**. The agent runs as root with SYS_ADMIN, SYS_PTRACE, CHECKPOINT_RESTORE, NET_ADMIN and SYS_TIME, unconfined seccomp and unconfined AppArmor. The synthetic child shares that trust boundary. The lab is unsuitable for untrusted tenants, secrets or user data. Never grant Pod creation or exec in this namespace to the existing requester Role. Reserve cluster setup, node image imports, local PV directories and runtime access for an administrator. The plugin needs read access to Nodes, namespaced Pods, Services, EndpointSlices and PDBs, Pod creation and pods/exec (get and create). The PVC path also reads the two claims and PVs. Workload Pods mount no API token. Use a private network, authenticated kubectl context and encrypted disks. Checkpoints can include all process memory. The lab stages them in private container temporary directories and relays them in memory over kubectl exec. Backend HTTP is plaintext inside the isolated network.

## Fast path

With Go 1.25+, Docker, kubectl, Bash and Python 3.11+, from the cMotion root with the companion checkout alongside it, run one or both commands. Each needs a fresh output path. The script starts two privileged K3s containers, pins an isolated kubeconfig to loopback, runs continuous traffic, injects controller failures and removes its own containers and network on exit. It never uses the current kubectl context. Allow disk space for the Docker build cache and K3s images.

```sh
CMOTION_SRC="$PWD" ../cMotion-testing/tests/native/local.sh /tmp/cmotion-memory
CMOTION_SRC="$PWD" LOCAL_PVC=1 ../cMotion-testing/tests/native/local.sh /tmp/cmotion-disk
```

The memory run keeps an open descriptor on the executable. The storage run uses two distinct static local PVs, an open append-only ledger and a SQLite database. The test is intentionally bounded. Do not substitute a real database, PostgreSQL Pod or existing PVC.

## Install on a dedicated pair

Use two compatible Linux workers with cgroup v2 and containerd's default runc handler. Use node names and hostname labels `worker-a` and `worker-b`. The first may also host the K3s control plane. Require a working DNS and IPv4 CNI, a schedulable pair and no competing controllers, webhooks or disruption budgets in the dedicated namespace. Keep the gateway and control plane online during moves. The lab does not perform Node drain.

1. From the cMotion checkout, build for the workers' architecture. Use the workstation plugin locally or cross-build for the controller. Use a private temporary directory as the build context. The lab Dockerfile requires Debian's CRIU 4.3.1-1 and SQLite packages. Archive the resulting image and import exactly that archive on both workers. Rolling Debian repositories may change, so keep the tested archive for reproducibility.

```sh
arch=amd64  # or arm64
make check native-lab NATIVE_ARCH="$arch"
export PATH="$PWD/bin/native-lab:$PATH"
work=$(mktemp -d)
cp "bin/native-lab/linux-$arch/motion" "$work/motion"
docker build --platform="linux/$arch" -t docker.io/library/cmotion-lab:v1 \
  --output "type=docker,dest=$work/image.tar" -f kubernetes/native/Dockerfile "$work"
```

2. Copy image.tar to both workers over an authenticated channel. On each worker run `sudo k3s ctr -n k8s.io images import image.tar` (or use the K3s-provided `ctr` symlink). Confirm the imported tag and resolved ID with `sudo crictl images`. The agent and gateway use imagePullPolicy Never. For the disk lab only, create a new empty directory with mode 0700 on each worker at `/var/lib/cmotion-lab/worker-a` or `/var/lib/cmotion-lab/worker-b` respectively. They must be independent local filesystems or directories with no aliases, other mounts, other PVs or external writers. The declared 64 MiB PV capacity is not a filesystem quota.

3. On one trusted controller, set KUBECONFIG explicitly for the disposable cluster. Review the manifests first. Use a new namespace, a fresh private persistent directory on a local filesystem with flock and directory fsync, and exactly one controller for the lab. Keep its journal, kubeconfig and executable available to the recovery guard. Never run a second controller with a separate journal.

```sh
kubectl config current-context
kubectl get nodes -o wide
kubectl create -f kubernetes/native/lab.yaml
kubectl -n cmotion-lab wait pod/motion-gateway --for=condition=Ready --timeout=90s
kubectl -n cmotion-lab wait endpointslice -l kubernetes.io/service-name=motion \
  --for=jsonpath='{.endpoints[0].conditions.ready}'=true --timeout=60s
journal="$HOME/cmotion-native-lab"
mkdir -m 700 "$journal"
```

For the disk variant only, install [local.yaml](local.yaml), wait for both PVCs, and append `--include-volumes` to seed, check and move. Never change mode mid-run.

```sh
kubectl create -f kubernetes/native/local.yaml
kubectl -n cmotion-lab wait pvc --all --for=jsonpath='{.status.phase}'=Bound --timeout=60s
```

4. Seed starts a new process once. Never use it for recovery. The following commands show the memory variant. Install the client from the companion checkout and confirm writes before moving.

```sh
kubectl cmotion seed pod/ledger -n cmotion-lab --to worker-a --journal "$journal"
kubectl create -f ../cMotion-testing/tests/native/client.yaml
kubectl -n cmotion-lab logs witness -f
```

Run the following in a second shell with the same environment. A check or move dry run verifies current ownership, gateway, Service UID, single ready EndpointSlice target, source health, workers, and any bindings. Only a real move schedules the candidate and tests its exact runtime and restore. The native experiment is synchronous. The host operator and Migration CRD remain dedicated to registered Docker workloads.

```sh
kubectl cmotion check pod/ledger -n cmotion-lab --to worker-b --journal "$journal"
kubectl cmotion move pod/ledger -n cmotion-lab --to worker-b --journal "$journal"
kubectl -n cmotion-lab get pods -o wide
cat "$journal/native.json"
```

Use the committed Target.Name for the reverse move. On rollback keep Source.Name. The terminal old Pod stays Succeeded for audit. An alternative to manual moves is the companion verifier, which selects the current owner and flags from the journal.

```sh
python3 ../cMotion-testing/tests/native/trial.py --plugin "$PWD/bin/native-lab/kubectl-cmotion" \
  --journal "$journal" --moves 6 --interrupt --out "$journal/trial"
```

## Recovery and troubleshooting

* Read native.json, the per-transaction JSON receipts, guard.log, client logs, Pod status and events. A move arms a local child guard before preparing the sandbox. It can act only after controller exit, exclusive lock acquisition and transaction ID match. A paused controller retains its lock. The guard is not a service and cannot survive loss of the controller host or a supervisor killing the whole process group.
* Before Commit, recovery checks the gateway and discards the receiver before resuming the original process. After Commit, recovery can only finish the destination. An acknowledgement lost after activation can leave the measured hold unknown (HoldMS is -1 on new builds). Never interpret a missing measurement as zero interruption. If the guard cannot finish, restore connectivity and run `kubectl cmotion recover pod/SOURCE_NAME -n cmotion-lab --journal "$journal"` using the original source name. Do not manually change the route, force-delete a Pod, seed, or resume an old checkpoint. Loss of both live copies, unknown fencing or an interrupted seed requires manual investigation. No cold fallback exists.
* Check `kubectl -n cmotion-lab describe pod NAME` for taints, affinity, image, security admission and resource failures. No CRIU on the host is required. A permission failure mounting a temporary filesystem during CRIU detection can indicate the runtime's AppArmor profile. Do not disable host security globally. An unsupported policy should end the trial.
* A stalled or round-limited pass leaves the source serving. Record it as a refusal. The maintenance profile targets 200 ms of residual transfer and a 999 ms estimated total. These are admission estimates, not limits on real hold or client latency. Snapshot cost, client contention and readiness reporting can dominate. A bridge may report exit 137 as its PID namespace is retired. Verify the exact source Pod is Succeeded and the receipt is Committed before treating that message as benign.
* A divergent prefix, torn record, unexpected file, unknown consumer, claim replacement or SQLite error must be investigated offline. No automatic truncation, claim reassignment or repair is attempted. Local replication supports this fixture's data format only. The maximum checkpoint is 24 MiB and each disk file is limited to 8 MiB. Keep trial durations and write counts bounded.
* Once all operations are terminal and evidence is saved, delete only the disposable lab namespace. For the disk variant, delete only the two lab PV objects after release. Retain leaves directory data behind. Protect it until explicitly disposing of the test machines. The experiment creates no cluster-wide controller or CRD.
