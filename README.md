# cMotion

**Live migration for Docker containers and Compose projects on Linux.**

Inspired by [vMotion](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/vmotion.md), cMotion moves a running application to another host for maintenance, preserving its memory, open files and managed volumes. In a [Docker Registry test](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/linux-validation.md#docker-registry), one upload continued from host `a` to `b` and back on the same client connection. The downloaded blob matched byte for byte.

## How it works

1. **Copy while serving.** cMotion copies memory and disk changes over SSH. It estimates the pause after each pass and can decline the move if writes outpace copying.
2. **Checkpoint and restore.** Your proxy queues new requests and drains backend connections. cMotion uses CRIU to checkpoint and stop the application, then transfers the final changes and restores it on the destination.
3. **Switch traffic.** After all restored services pass their health checks, the controller [records the new owner](docs/design.md#durable-decision) before releasing traffic. Recovery follows that decision to keep writes on one host.

## What clients experience

On [two NixOS hosts in one EC2 availability zone](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/subsecond-validation.md), **60 of 65 moves completed** across single containers and five-service Compose projects. Five attempts ended before cMotion held traffic. All 52,296 writes passed verification.

| Across completed moves | Median | Longest |
| --- | ---: | ---: |
| Total migration time | 5.42 s | 5 min 56 s |
| Application hold from pause request to activation | 498.5 ms | 783 ms |
| Gap between the last source response and first destination response | **535 ms** | **764 ms** |

The default [pause budget](docs/design.md#convergence) targets 500 ms and rejects estimates above 999 ms. Actual pauses can be longer. See the [Sydney–Frankfurt trials](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/freeze-validation.md) for experiments with delayed source exit.

## Workload requirements

This release candidate needs two [compatible x86-64 Linux hosts](docs/operations.md#eligibility) with rootful Docker, CRIU and SSH. Both must be online. There’s no automatic failover.

We also tested [Ubuntu 24.04, Debian 13 and Fedora 44](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/linux-validation.md) in matched pairs. Check the [runtime requirements](docs/linux.md) first. Debian's packaged runc 1.1 restored into the wrong cgroup. On a cold disk, pre-copy alone delayed requests by over five seconds.

- cMotion manages the service or [Compose project](docs/compose.md) as a unit. Existing deployments require a separate import.
- Each volume needs a single writer. cMotion copies [private ext4 images](docs/design.md#disk-consistency) between hosts, so shared storage is unnecessary.
- Your application must drain external connections. A [traffic hook](docs/operations.md#handoff-contract) must control all incoming requests.

## Try the demo

In the [two-host lab](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/README.md), start `demo` on `a`. Run as root on the controller using the private IP of `a`.

```sh
url=http://10.42.0.11:18080/state
curl -fsSi -w '\n' "$url"
cmotion check demo b && cmotion move demo b
curl -fsSi -w '\n' "$url"
cmotion status
```

After a successful move, `X-Backend` changes from `a` to `b`. **The startup ID stays the same.** This random value lives in memory and appears first in the response body.

## Request moves from Kubernetes

The optional [Kubernetes operator and kubectl plugin](kubernetes/README.md) let a team check, move and evacuate registered Docker services and Compose projects from a namespace. The existing cMotion controller still owns the application and its journal. This alpha integration leaves Kubernetes Pods, volumes and node scheduling alone. See the [live Kubernetes test results](kubernetes/validation.md).

After installing the operator and registering `demo`, preview the move or submit a check.

```sh
kubectl cmotion move demo --to b --dry-run
kubectl cmotion check demo --to b
kubectl get migrations -n cmotion-system
```

## Experimental native Pod migration

A [native planner and restore-only RuntimeClass](kubernetes/runtime/README.md) extend this work to existing Kubernetes workloads. Use `kubectl cmotion check pod/postgres-0 --to worker-02` to inspect the selected namespace. Use `kubectl cmotion move deployment/api -n sales --to worker-02 --dry-run` to preview controller and placement constraints. The isolated two-worker experiment restores Redis, Memcached and PostgreSQL under the destination kubelet, transfers storage ownership and evacuates a cordoned worker. See the [compatibility matrix](kubernetes/runtime/architecture.md) and [measurements](kubernetes/runtime/validation.md) before trying the disposable lab. The optional [NativeMigration lab](kubernetes/runtime/requests.md) adds a separate request and verified status path for the disposable cluster. General live moves remain disabled.

In [22 dedicated EC2 trials](kubernetes/runtime/ec2.md), the native runtime completed 216 moves and 68 intentional rollbacks with 558,842 verified writes. Eighteen moves traced back to pre-existing Pods, including Deployment and StatefulSet members. Median hold was 5.43 seconds and the fastest was 872.7 ms. The qualification runner requires disposable workers.

In the [standalone Pod speed trials](kubernetes/runtime/speed.md), 1 GiB Redis workloads stayed below one second on 21 of 25 completed moves. One more attempt stopped before holding traffic. The final six had a median client gap of 974 ms and a worst gap of 983 ms. None of the 1 GiB moves reached 500 ms. Four smaller tuned Redis and Memcached trials reached that target on all 80 moves. These experiments used a relay and dedicated workers without PVCs.

A separate [two-worker K3s lab](kubernetes/native/README.md) moves a synthetic process between Kubernetes-managed Pods and can replicate an append-only ledger and SQLite database between two dedicated local PVCs. It requires a purpose-built supervisor and elevated privileges. Existing applications and arbitrary claims are outside this experiment. See the [runtime decision](kubernetes/native/architecture.md) and [native measurements](kubernetes/native/validation.md).

## Build the CLI

Requires Go 1.25 or newer and Make.

```sh
make check build
./bin/cmotion --help
```

[Linux setup](docs/linux.md) · [NixOS setup](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/nixos.md) · [Operator guide](docs/operations.md) · [Design](docs/design.md) · [Tests and benchmarks](https://github.com/Blueteam-au/cMotion-testing)

[Apache-2.0](LICENSE) · [NOTICE](NOTICE) · © 2026 Blueteam.au
