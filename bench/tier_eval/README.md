# Experimental phase-1 components — NOT approved for model/agent runs

`bridge.py` filters an authenticated loopback HTTP endpoint to one fixed loopback upstream and one model; it does not provide any transport into a network-unshared namespace. It has not been validated against Pi or hostile clients. Streaming is deliberately disabled, which may be incompatible with Pi. Do not expose it broadly or use production credentials while developing it. Request limits and socket timeouts are not yet a complete resource-exhaustion defense.

`transport.py` implements an experimental single-connection inherited-socketpair relay: guest binds namespace loopback, host connects only to a specified loopback port. Its byte caps and absolute deadline are tested with socketpairs, not yet with bwrap or Pi. It is not a complete launcher: only connect the host side to the authenticated filter, pass no other host FDs, and construct a fresh pair for each request. It cannot yet serve a multi-request Pi session or streaming. A sandbox-controlled inherited FD is an attack surface; audit and adversarial namespace validation remain mandatory.

`owned_monitor.py` is an experimental cgroup-v2 owned-descendant monitor; it is not cleared for GPU runs. It requires a delegated writable cgroup parent, samples RAM/PSI/GTT/VRAM/GPU activity and kills only its newly created child cgroup on exit. It does not yet detect GPU contention, OOM events, unexpected clients or individual GPU processes, verify PCI identity, enforce resource caps, or validate real cgroup cleanup and race/signal handling. The parent must not have unrelated workloads in its descendants and must not be writable by the monitored process. Do not use it as a production safety guarantee.

Run the CPU-only mocked tests from the repository root:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s bench/tier_eval -p 'test_*.py' -v
```

PCI identity, cgroup limit and OOM parsing helpers are unit-tested but are not wired into the launcher and provide no run-time protection. The abort test simulates kernel cgroup files and a child; it is not a real kernel/cgroup integration test. All isolation, real Pi tool execution, sandbox bridge transport, telemetry and production-safety gates remain outstanding.

## Docker CPU-only guard (experimental)

`docker_guard.py` creates one uniquely named container from an already-local image, with no network, host mounts or GPU devices, and with memory, CPU and pids limits. It samples host card/RAM telemetry, checks PCI identity and Docker OOM state, applies a wall deadline, and removes only its owned container. This is **not** a GPU/inference guard: it does not monitor a separate model server, check contention/clients, or prevent an already-running GPU workload from changing resource use. It does not collect the container's stdout or validate a Pi sandbox. Do not mount the Docker socket or give it to the agent. Docker daemon access is privileged even when the container is restricted.

Example CPU-only smoke (a fresh log path is required):

```sh
python3 bench/tier_eval/docker_guard.py --image pipeline-kit-tools:check --timeout 8 --log /tmp/tier-guard-unique.jsonl -- /bin/sh -c 'test ! -e /dev/dri && test ! -e /var/run/docker.sock'
```

The proposed `bwrap --preserve-fds` transport invocation is unavailable in the installed bubblewrap 0.13.1. The transport's documentation is aspirational, not an executable launcher; find and validate a different mechanism without exposing host networking or sockets. Do not conclude that mock Pi transport has been validated.

## Supported fd transport proof (not a launcher)

`test_bwrap_fd.py` demonstrates that a deliberately supplied socketpair can cross this bwrap version as standard input without `--preserve-fds`, including one HTTP-shaped mock exchange through the single-request relay. It uses no secrets or production endpoint. It does not test Pi, streaming, the authenticated bridge, or a hardened sandbox. A separate supervised helper would need to retain fd 0 without handing that descriptor to Pi, support bounded multiple requests, and satisfy all plan safety gates before any model use.

## Pi CPU-only tool smoke

`PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s bench/tier_eval -p 'test_pi_guest_mock.py' -v` runs Pi read/write/edit/bash using a scripted streaming fake inside an unshared bubblewrap namespace. It checks a handful of negative probes and fixture output. It does not exercise the host bridge/socketpair, enforce cgroup resource limits, or clear the sandbox for hostile models. A real delegated-cgroup smoke failed closed on missing child `memory.current`; see the plan checkpoint. Neither this test nor the monitor is cleared for GPU runs.

## Integrated CPU mock and delegated scope (still not cleared)

`test_integrated_mock.py` runs actual Pi through namespace loopback, a supervised
`framed_transport.py` socketpair helper, the authenticated fixed-model bridge,
and a host-side scripted fake. Each response is buffered (including SSE) with a
byte cap, not live-streamed. The helper is sequential, not a production proxy;
its timeout is an inactivity timeout, not an absolute deadline. An agent can
reach the guest helper and fake bearer credential. This is not a security review,
resource-exhaustion proof, approved launcher, or authorization to use real models.

`delegated_scope.py` moves itself to a child of a fresh transient systemd user
scope and enables the memory/pids/cpu controllers for owned sibling cgroups.
The parent scope's resource limits apply, but the monitor still lacks mandatory
GPU contention/client/process attribution, PCI/OOM wiring and comprehensive
cleanup verification. No GPU-capable launcher exists; do not use it for models.

## Scripted CPU task runner

`PYTHONDONTWRITEBYTECODE=1 python3 bench/tier_eval/task_runner.py --output /tmp/tier-task-unique.json` runs a single fixed scripted fake-model tool smoke and records six checks. When invoked through `systemd-run --user --scope -p Delegate=yes -p MemoryMax=768M -p TasksMax=96 python3 bench/tier_eval/delegated_scope.py`, it creates a limited child cgroup for the guest and its descendants, checks OOM counts, kills remaining descendants and waits for it to become unpopulated. Without that scope, the mock still runs without cgroup containment and records `agent_scope: not-enabled`. This is not approved for hostile models or GPU work: process stdout/stderr are bounded, but workspace/tool/session output is not; runner-level timeout/OOM/cleanup paths need dedicated tests, and server and agent are not monitored together. Result publication is atomic and exclusive, but is not a complete attempt journal. Docker ownership unit tests are mock-only and do not clear GPU use.

## Disposable real-model arithmetic smoke

`model_runner.py --output NEW.json --log NEW.jsonl` starts one uniquely named
Docker llama-server with the qwen4 optimization driver's local image/model and
16 GPU layers, then performs one short arithmetic request. A separate supervisor
samples RAM, GTT, VRAM, PSI, PCI identity, Docker OOM/running state, newly seen
GPU device holders and production-port connections, enforcing a 240-second
wall deadline and removing only its container. The result is atomically
published; the telemetry log is separate. It refuses to start while a GPU
llama-server is visible or the production port has established connections.
This is a simple model smoke, **not** a Pi agent task or a full benchmark, and
process/device-holder and connection snapshots cannot prove exclusivity or
exclude all other GPU clients. Docker/polling delays and abrupt SIGKILL/power
loss can leave an orphan container; inspect `docker ps -a --filter name=tier-model-`
and remove only the identified owned container if necessary. The guest sandbox
and real Pi-to-model integration remain unreviewed and are not enabled here.

## Experimental combined Pi/model path — not cleared for a real trial

`pi_model_runner.py` connects Pi via the framed socketpair and fixed-model
bridge to the disposable model container, while `model_runner.run` continues
sampling GPU/host telemetry, OOM/container state and the deadline. The agent
must run in a fresh delegated scope; its work, agent configuration and /tmp are
namespace tmpfs mounts charged to a 512 MiB/64-process cgroup, not writable
host-directory binds. Its result pipe is capped before writing the host result
file. On exit/abort the supervisor kills the owned guest cgroup, waits for it to
empty, and removes only its owned model container. No model or Pi defaults were
changed. The temporary model ID is local to this run.

Checkpoint: targeted mock tests cover partial cgroup setup, failed preflight,
resource abort after agent launch, and cleanup error reporting. They do **not**
prove real cgroup enforcement or cleanup, tmpfs charging under this kernel,
concurrent bridge shutdown, agent output flooding, signal/race behavior, or
model/Pi compatibility. No real trial has been run: snapshots cannot prove GPU
exclusivity, and the integrated isolation/cleanup path is not yet validated.
The existing warning about orphaned containers after SIGKILL/power loss applies.

Resume: first run an end-to-end *fake upstream* in a transient delegated scope,
including adversarial tmpfs/output flooding, OOM, timeout, signal, and detached
child tests, checking both cgroup and owned container removal. Review telemetry
and ensure no pre-existing clients or GPU workloads are disrupted. Only after
those gates and an independent safety review should a short real trial be
considered. Expected scope entry is `systemd-run --user --scope -p Delegate=yes
-p MemoryMax=24G -p TasksMax=400 python3 bench/tier_eval/delegated_scope.py
python3 bench/tier_eval/pi_model_runner.py --output NEW.json --log NEW.jsonl`;
this command is a resume recipe, not authorization to run it now.

## Later checkpoint: scoped tests and first trial

The preceding resume paragraph describes the earlier state. Since then, the
actual `Agent` passed a delegated-cgroup scripted Pi/bridge smoke, a tmpfs OOM
probe, and a detached-child cleanup probe. The agent child now disables swap.
A first authorized, monitored real Pi/model task ran but **failed** its exact
output check despite Pi exiting zero; its discarded transcript makes the cause
unknown. Future results contain a bounded, untrusted Pi stdout tail for
diagnosis. The reranker was restored and owned model container removed. See the
latest checkpoint in `bench/tier-evaluation-plan.md` for commands, telemetry,
and remaining untested races and safety limitations. This is not a general
approval of the sandbox or proof of GPU exclusivity.
