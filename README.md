# cMotion

cMotion moves a running Docker service or Compose project between NixOS hosts during planned maintenance. It copies memory and volume changes over SSH while the application serves requests. At cutover, it holds new requests until CRIU restores the application and the destination passes its health checks.

Across 60 completed moves in [two-host EC2 tests](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/subsecond-validation.md), the median gap between client responses was **535 ms** and the longest was **764 ms**. Five other attempts ended before cMotion paused traffic. Actual downtime can exceed the [configured budget](docs/design.md#convergence).

## Build the CLI

Requires Go 1.25 or newer and Make.

```sh
make check build
./bin/cmotion --help
```

## Move a service

This release candidate is for controlled pilots with [single-writer workloads](docs/operations.md#eligibility). [Configure both hosts](https://github.com/Blueteam-au/cMotion-testing/blob/main/docs/nixos.md) and [start the demo](docs/operations.md#start-the-demo) on `a`. To move it to `b`, run these commands as root on the controller.

```sh
cmotion check demo b && cmotion move demo b
cmotion status
```

[Operator guide](docs/operations.md) · [Compose guide](docs/compose.md) · [How it works](docs/design.md) · [Tests and benchmarks](https://github.com/Blueteam-au/cMotion-testing)

[Apache-2.0](LICENSE) · [NOTICE](NOTICE) · © 2026 Blueteam.au
