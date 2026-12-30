# Setting up two Linux hosts

These instructions configure Docker hosts. For native Kubernetes workloads, start with the [read-only inspection guide](../kubernetes/runtime/README.md). The [Debian worker experiment](../kubernetes/runtime/ec2.md) uses a separate installation on disposable machines.

Use two dedicated x86-64 machines from the same image. Start with the [tested versions and limitations](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/linux-validation.md) and the [workload requirements](operations.md#eligibility). To try a live move with a working proxy and continuous writes, use the [disposable Linux lab](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/linux.md).

The examples use root on two hosts with systemd, cgroup v2, rootful Docker, runc, CRIU, OpenSSH, util-linux, iproute2 and e2fsprogs. Use a kernel with checkpoint/restore, soft-dirty tracking, loop devices, ext4 and tmpfs `noswap` support. Match CPU features, kernel release, container stack, Docker settings and binary hashes. A package name alone cannot establish compatibility.

## Install the same build twice

Build once with Go 1.25 or later. Copy the resulting binary, `LICENSE` and `NOTICE` to each host.

```sh
make check
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -buildvcs=false -o cmotion .
```

Run on both hosts from the directory containing those three files.

```sh
install -m 755 cmotion /usr/local/bin/cmotion
install -d -m 755 /usr/local/share/doc/cmotion
install -m 644 LICENSE NOTICE /usr/local/share/doc/cmotion/
install -d -m 700 /etc/c4-migrate /var/lib/c4-migrate /run/c4-migrate
modprobe loop
criu check
criu check --feature mem_dirty_track
sha256sum /usr/local/bin/cmotion "$(command -v criu)" "$(command -v runc)"
```

Keep `/var/lib/c4-migrate` on persistent, encrypted storage. It includes the ownership journal and managed disks. The separate `/run/c4-migrate` mount holds live checkpoints. Size it for the workload and leave RAM for the restored processes. See [sizing](operations.md#sizing).

For the 32 GiB test hosts, this was the equivalent `/etc/fstab` entry. Configure it once on each host before starting workloads.

```fstab
tmpfs /run/c4-migrate tmpfs size=12288M,mode=0700,noswap,nosuid,nodev,noexec 0 0
```

```sh
systemctl daemon-reload
mount /run/c4-migrate
findmnt -rno FSTYPE,OPTIONS --mountpoint /run/c4-migrate
```

Expect `tmpfs`, `mode=700` and all four `no*` flags. If the kernel rejects an option, fix the host before proceeding. Never replace an active staging mount.

## Configure Docker

Merge [docker.json](../examples/docker.json) into `/etc/docker/daemon.json` on both hosts. It enables [experimental checkpoint support](https://docs.docker.com/reference/cli/docker/checkpoint/) and registers `c4-restore`. Leave `runc` as the default. Ensure Docker’s runtime can find the same CRIU installation as the worker.

For [Compose](compose.md), also duplicate the runtime for each service slot, starting at zero. For a two-service project use `c4-restore-0` and `c4-restore-1` with `CriuImagePath` set to `/run/c4-migrate/slot-0/fin` and `/run/c4-migrate/slot-1/fin` respectively. Enable `migration.stageStopped`. The [lab generator](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/linux_runtime.py) renders the entire file with `--slots 2`.

Validate the configuration, then restart Docker in a maintenance window with workloads stopped.

```sh
dockerd --validate --config-file /etc/docker/daemon.json
systemctl restart docker
docker version
docker info --format '{{.CgroupDriver}} {{.CgroupVersion}} {{.DefaultRuntime}} {{.ExperimentalBuild}} {{json .Runtimes}}'
```

Check for `systemd 2 runc true` and the configured runtimes. The daemon must accept [Engine API v1.45](https://docs.docker.com/reference/api/engine/) over `/run/docker.sock`. Containers must use matching image IDs on both hosts.

Compare the runc version shown by the Docker server with `runc --version`. cMotion rejects runc 1.1 before holding traffic. A [Debian 13 test](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/linux-validation.md#debian-recovery) restored a task without its configured memory limit. A matching version alone cannot guarantee a correct restore.

### Go servers and Multipath TCP

[CRIU 4.3.1](https://github.com/checkpoint-restore/criu/blob/v4.3.1/criu/sk-inet.c) cannot dump a Multipath TCP listener. [Go 1.24 and later](https://go.dev/doc/godebug) can use one by default. On MPTCP-capable kernels, cMotion uses `nsenter` and `ss` to check for those listeners on the main application process during preflight. Docker's own DNS listener can share the network namespace.

For an affected Go server, set `GODEBUG=multipathtcp=0` on the service before starting it. Keep any other required Go settings. See the [Registry upload example](https://github.com/Blueteam-au/cMotion-testing/blob/main/tests/live/linux.md#docker-registry). Changing an existing service's startup command requires a planned [offline update](operations.md#offline-application-update).

### SELinux

Keep SELinux enforcing on both Fedora hosts. Check `getenforce` and confirm `docker info` lists SELinux. cMotion uses Docker's standard private `container_t` and `container_file_t` labels. It [mounts each dedicated filesystem with the task's context](https://man7.org/linux/man-pages/man8/mount.8.html) and tells [CRIU](https://github.com/checkpoint-restore/criu/blob/criu-dev/Documentation/criu.txt) to restore with the new host's labels. Custom label types require separate qualification. Never relabel an unrelated host directory to make a test pass.

## Connect the worker

Use private addresses. In this example `a` (10.42.0.11) is the controller and `b` (10.42.0.12) is its worker. On `a` generate a dedicated Ed25519 key in a root-only directory. Keep the private half on `a`.

```sh
install -d -m 700 /var/lib/c4-migrate/ssh
ssh-keygen -t ed25519 -N '' -f /var/lib/c4-migrate/ssh/worker
```

Authorize only the public half on `b`. Add one line to root’s `authorized_keys`, substituting the controller address and public key. Use a host that permits restricted public-key authentication for this command.

```text
restrict,from="10.42.0.11",command="/usr/local/bin/cmotion worker" ssh-ed25519 CONTROLLER_PUBLIC_KEY
```

On `a`, pin `b`’s independently verified host public key as `c4-b ssh-ed25519 WORKER_HOST_PUBLIC_KEY` in `/var/lib/c4-migrate/ssh/known_hosts`. Add this host to root’s SSH configuration.

```sshconfig
Host c4-b
    HostName 10.42.0.12
    HostKeyAlias c4-b
    User root
    IdentityFile /var/lib/c4-migrate/ssh/worker
    IdentitiesOnly yes
    StrictHostKeyChecking yes
    UserKnownHostsFile /var/lib/c4-migrate/ssh/known_hosts
    ForwardAgent no
```

## Configure a service

Install a root-owned executable [traffic hook](operations.md#handoff-contract) on `a`. Block direct client access to the backend ports. The example serves an empty private volume over HTTP. It requires a hook that handles the workload name `web`.

Save this as `/etc/c4-migrate/config.json` with mode `0600` on both hosts. Change only `node` to `"b"` on the worker. Replace the example addresses and hook path consistently.

```json
{
  "controller": "a",
  "node": "a",
  "nodes": {
    "a": {"address": "10.42.0.11"},
    "b": {"address": "10.42.0.12", "ssh": "c4-b"}
  },
  "hook": "/etc/c4-migrate/handoff",
  "migration": {"profile": "balanced", "autoRecover": true},
  "workloads": {
    "web": {
      "image": "python@sha256:3ed2b2d6f92e4b4fce1ae0ea0e6759f05799626387ec288962e947565ab7d3dc",
      "command": ["python", "-B", "-m", "http.server", "8080", "--directory", "/data"],
      "port": 8080,
      "healthPath": "/",
      "matchBody": true,
      "memoryMiB": 256,
      "volume": {"target": "/data", "sizeMiB": 512}
    }
  }
}
```

Run `cmotion validate` on each host. Pull the image on both. This example uses the same digest as the [network holder](../internal/migration/config.go). For your own workload pull both images.

After confirming the hook holds and drains requests, run on `a` for a **new, empty deployment**.

```sh
cmotion bootstrap web a
cmotion health web
cmotion check web b && cmotion move web b
cmotion status
cmotion health web
```

Confirm the new owner and route, check the application’s state and measure client response times independently. A successful preflight checks compatibility and capacity. Only a real migration exercises restore, traffic activation and the application’s behavior under load. See [recovery](operations.md#incident-recovery) before intervening in an unfinished job.

Measure from the first disk read through cleanup. On Fedora, a cold disk copy produced a [5.65 second gap](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/linux-validation.md#disk-pressure) during pre-copy even though both cutovers took under a second. If concurrent reads delay application writes, try a [baseline disk limit](operations.md#migration-tuning) and repeat the test on fresh data.
