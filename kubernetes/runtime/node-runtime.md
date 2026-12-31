# Check a worker's runtime before evacuation clearance

The Kubernetes API can stop listing a Pod while containerd still holds objects from that Pod. Use `--node-runtime-evidence` on an all-namespace node plan or native evacuation preview. It adds a source-side comparison and can prevent `evacuation.inventoryClear` from becoming true. The inventory has no authority to move a Pod, force a drain or power down a machine.

## Collection

Build `cmotion-cri` for the worker as described in the [runtime guide](README.md). Use a trusted administrator channel to the actual source. The local containerd socket requires full node trust. Keep it out of application Pods. The collector only reads CRI v1 and the local Linux boot ID. It never connects to the Kubernetes API and does not take a kubeconfig. Supply the observed Node name and UID.

On the administration host get the UID of the worker and check the intended context.

```sh
kubectl config current-context
kubectl get node worker-01 -o jsonpath='{.metadata.uid}{"\n"}'
```

On that worker substitute its actual UID. Use `/run/containerd/containerd.sock` by default. K3s uses the other allowed path in this example.

```sh
umask 077
cmotion-cri inventory --node worker-01 --node-uid "$node_uid" \
  --socket /run/k3s/containerd/containerd.sock > runtime.json
```

Get the file back through the trusted channel and run the plugin promptly. The file is one compact, unmodified JSON object. A pipe with `--node-runtime-evidence -` also works. Only one evidence input can use stdin.

```sh
kubectl cmotion evacuate node/worker-01 --to worker-02 --all-namespaces \
  --dry-run --audit-routes --audit-volumes --node-runtime-evidence runtime.json
```

No additional Kubernetes verbs are needed for the runtime comparison. The other flags still require their [documented inventory permissions](README.md#inspect-an-existing-workload). Combine this check with independent mount and backend observations where needed.

## What is checked

The [CRI client](../cri/inventory.go) uses unfiltered [CRI v1 lists](https://github.com/kubernetes/cri-api/blob/v0.34.1/pkg/apis/runtime/v1/api.proto). In containerd 2.1.4 the [sandbox list](https://github.com/containerd/containerd/blob/v2.1.4/internal/cri/server/sandbox_list.go#L26-L35) and [container list](https://github.com/containerd/containerd/blob/v2.1.4/internal/cri/server/container_list.go#L26-L35) read separate stores. There is no shared revision. Check runtime and network readiness, read both lists twice, compare sorted identity, attempt and state records, then check readiness, version and boot again. The five-second local deadline bounds the observation. A failure to read either full response aborts collection.

The [private receipt](../internal/cristatus/inventory.go) hashes workload coordinates and runtime identifiers. It omits raw labels, annotations, container arguments, mount paths and images. Its checksum detects accidental edits. The sender and the node identity must be trusted. It cannot authenticate a supplied file. The limits are one record, 8 MiB, 4,096 sandboxes and 16,384 containers. The local CRI can hit a response size limit earlier. Do not trim or concatenate receipts.

The [plugin](../internal/plan/node_runtime.go) checks the Node UID, boot, containerd version and a timestamp no more than 30 seconds old or five seconds ahead. For each running Pod including retained DaemonSet members, it requires one ready sandbox. It joins regular containers and restartable init containers to their exact Pod, sandbox, name, runtime ID and restart attempt. A normal init container must no longer be running. Ephemeral containers, unclassified tasks, name mismatches, inactive source Pods still running in CRI and unmatched ready sandboxes prevent a clean result. A verified retained DaemonSet may remain, so inspect its purpose before maintenance.

The optional [journal check](../cmd/cmotion-decision/evacuation.go) requires a strictly newer observation on each queue read after the first checked inventory. Inactive records are counted while other workloads are moving. At final clearance even a NotReady sandbox or an exited container blocks the runtime check. This conservative policy can require waiting for kubelet garbage collection. Some retained workloads can keep old records indefinitely. Never delete a sandbox or force garbage collection to make a check pass.

The first journaled runtime check records the UID of each retained DaemonSet Pod and its controller. A driver replacement blocks clearance even when the Pod and container counts remain the same. A replacement under the same Pod UID also changes the runtime task identity. In the NFS qualification run, the independent checker compares the exact sandbox and each of the three task IDs at every observation. In the [attached VM experiment](requests.md#move-an-attached-statefulset-disk), the retained Pod must be the pinned registrar DaemonSet using its single original task. The external attacher stays on the other worker.

For a [NativeMigration](requests.md) evacuation the coordinator checks the all-namespace API inventory again after the final journal update and before publishing success. It requires the original driver identities and refuses extra Pod, volume or EndpointSlice references. The runtime sample and the API reads remain separate in time. Once published, status describes the completed checks. A later maintenance decision requires fresh evidence.

## Diagnosing a refusal

Check `evacuation.runtime`. Look for `unmatchedObservations`, `conflictingPods` or `createdOrUnknownContainers` first. Inspect the source with the node administrator and repeat the complete collection after kubelet has reconciled. If only `notReadySandboxes` or `exitedContainers` remain, allow normal cleanup and take a new sample. Missing `evacuation.runtime` means no runtime audit took place. A successful command can still report blockers.

Recheck immediately before maintenance. Matching samples can miss activity between calls or after the observation. This protocol covers containerd's CRI store. It cannot rule out an unregistered process, a different runtime endpoint, an isolated host, a network partition or writes through another storage client.

## Local results

On 30 December 2026 UTC two disposable K3s trials checked 24 inventories including two real, conflicting samples taken before the last move. Both were presented to the empty Kubernetes inventory and both were refused. Each fresh post-move check still showed inactive records, which also blocked queue completion. Kubelet eventually removed all of them.

| Initial CRI membership | Evacuation (ms) | Cleanup within evacuation (ms) | Median application hold (ms) | Verified writes |
| --- | ---: | ---: | ---: | ---: |
| Four Pods and four containers | 99,451.6 | 47,115.8 | 5,318.3 | 27,889 |
| Four Pods and five containers including a restartable init sidecar | 81,169.5 | 22,201.7 | 6,009.25 | 27,264 + 6,721 |

The worker cleanup measurements begin after the applications resumed. They include fresh observation and refusal checks. Across both runs there were 16 commits, seven intentional rollbacks, 13 coordinator deaths, two receiver deaths and three dial retries. No integrity failure was detected. The worst client gap was 8,074.803 ms and no application hold met the one-second goal. The workers shared a Linux kernel. See `cMotion-testing/tests/runtime/README.md` and `2026-12-30-local-native-node-runtime-{trials,moves}.csv` for reproduction and per-move measurements.
