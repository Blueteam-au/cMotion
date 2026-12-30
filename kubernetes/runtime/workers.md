# Compare Linux workers before a move

`kubectl cmotion plan` can compare the workers of an existing Pod, Deployment, StatefulSet or node with a proposed destination. `--worker-evidence` is optional. It adds no cluster permissions beyond the existing Node reads. It cannot authorize a move.

Kubernetes reports the kernel release and machine architecture. Those fields alone miss differences in CPU features, page size and the tools used to restore a process. In CRIU 4.3.1, the [AArch64 CPU hooks](https://github.com/checkpoint-restore/criu/blob/v4.3.1/criu/arch/aarch64/cpu.c#L11-L39) return success without comparing CPU information during ordinary dump and restore. The standalone CPU commands return an unsupported error. The [x86 implementation](https://github.com/checkpoint-restore/criu/blob/v4.3.1/criu/arch/x86/cpu.c#L366-L429) checks features according to the selected capabilities. Keep CRIU's own checks enabled. A successful `criu check` on each worker does not establish compatibility between them.

## Collect on each worker

Build the client on the workstation and copy just the Linux `cmotion-worker` binary to each trusted worker. Use the worker's architecture.

```sh
make native-runtime NATIVE_ARCH=amd64
ls bin/native-runtime/linux-amd64/cmotion-worker
kubectl get node worker-01 worker-02 -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
```

Use a trusted management channel, a private directory and the host's own procfs, sysfs and cgroup namespace. Pass the name and UID read above. Check which files the configured handler actually uses. Supply the paths of the native ELF binaries, following any launcher script to its target. For example, on the first worker with these paths and `NODE_UID` set to its own UID, run

```sh
umask 077
./cmotion-worker inspect --node worker-01 --node-uid "$NODE_UID" \
    --runc /usr/bin/runc --criu /usr/sbin/criu > worker-01.json
```

Repeat with the correct worker name, UID and output filename on the destination and any other source. Collect close together. Return the unmodified files privately to the workstation. The collector needs read access to those files. It never invokes the binaries, opens a runtime socket, reads Kubernetes credentials or changes a mount.

```sh
cat worker-01.json worker-02.json | bin/native-runtime/kubectl-cmotion \
    plan pod/postgres-0 -n sales --to worker-02 --worker-evidence -
```

The plugin also accepts a regular file. When combining worker, CRI, mount, EBS and CSI observations, at most one input can use stdin. The worker stream accepts up to 256 compact JSON objects and 1 MiB. Keep receipts private. Their checksums detect accidental changes. A trusted operator must still establish their provenance and the identity of the machine used to collect them.

## Read the result

The collector reads the same facts twice in at most 30 seconds. Each worker must be Linux amd64 or arm64 with cgroup v2 and CPU, memory and PID controllers. CPU records must describe contiguous logical processor numbers starting at zero, one CPU model and the same reported features on every processor. The comparison uses the x86 microcode field when available. It ignores fluctuating clock speeds and feature ordering.

* Missing, extra, repeated, malformed or stale observations abort inspection. The plugin checks each Node UID, boot ID, architecture and kernel release against the API. Samples may be up to 120 seconds old or five seconds ahead of the workstation. Their collection times must be within 30 seconds of one another.
* `workerChecks` compares each source with the destination. The report includes comparison results instead of binary digests, boot IDs, CPU details or paths. A shared boot, different kernel or CPU profile, processor count, page size, cgroup controllers, CRIU bytes or runc bytes blocks the affected Pods and the overall plan.
* `securityModules` is `same-names`, `different` or `unobserved`. An unreadable or missing `/sys/kernel/security/lsm` leaves the comparison unresolved and blocks the plan. Verify that securityfs is available through the trusted host environment. Never disable a security module to make a check pass.
* A supplied worker comparison must match when opening the experimental evacuation queue. Once used, it must remain present and match at subsequent observations, including the final inventory. The queue consumes trusted plan output. It cannot authenticate the host or detect replay of a previously captured report by itself.

The comparison is deliberately conservative. It can reject compatible heterogeneous systems. Equal names do not establish equivalent AppArmor, SELinux, seccomp or other effective policy. The selected files may differ from the files used by an already running task. Library dependencies, CPU affinity, NUMA placement, per-process instruction state, kernel configuration, CRIU features, runtime namespace handling and application continuity need separate verification. Repeat the comparison before cutover. Any reboot invalidates the previous observations.

## Reproduce the two CoreDNS inspections

In the companion checkout run the following with the [local lab prerequisites](README.md#run-the-experiment) and a fresh output directory on each invocation. The second command needs ARM64 QEMU with hardware acceleration.

```sh
export CMOTION_SRC="$(cd ../C4-Migrate && pwd)"
WORKER_CHECK_ONLY=1 CSI=0 tests/runtime/local.sh /tmp/cmotion-worker-container
WORKER_CHECK_ONLY=1 CSI=0 SYSTEMD_CGROUP=1 tests/runtime/vm.sh /tmp/cmotion-worker-vm
```

Both trials used a running CoreDNS Pod before installation of the RuntimeClass and webhook. Docker Desktop exposed a shared boot and unobserved security modules, so the worker comparison blocked the plan. Two separate ARM64 Linux guests running systemd matched the measured properties and reported different boot IDs. Both trials rejected incomplete, repeated and altered observations. The original CoreDNS Pod UID and CRI container ID remained unchanged. These were read-only inspections and contribute zero migrations to the performance series.
