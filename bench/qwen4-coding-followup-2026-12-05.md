# Qwen4 coding follow-up — stopped on resource pressure, 2026-12-05

**No new scored model responses were obtained.** At approximately 17:25 CET a bounded attempt to run Flint on two existing synthetic coding tasks was stopped by the resource watchdog during model load. Do not interpret this as a model quality result. Further GPU tests were stopped; no Qwen3.8 GSQ or real Pi-agent run was attempted. This continuation ended well before 30 minutes.

## Prior evidence for a decision

The existing `comparison-summary-2026-12-05.md` reports the same 30 synthetic tasks, two samples each, at low effort and a 16,384-token output cap: Qwen4 96.9%, Qwen3.8 27B 98.3%, Inkling 95.1%. Qwen4 lost credit on `c-glob:0` (output limit) and `c-expr:1` (2/16 tests); see the source summary and JSONL for complete caveats. Qwen3.8 there is the base, **not GSQ**. The older `flint-2026-10-24.md` reports Flint 98% on a 30-task synthetic suite, but that is a different date, backend version and run; it is not a controlled comparison with the Qwen4 run. These small, mostly ceiling-scoring sets and scripted answer checks are **not agent benchmarks** and are insufficient to choose a Pi default. `pi-adapter-matched-summary-2026-12-05.md` is a separate base/adapter synthetic comparison, not a Qwen4 evaluation.

## Attempt and safety

Before the attempt, `/running` showed only the two persistent embedding/reranking backends, no established port-11434 clients were observed, card1 mapped to AMD PCI 03:00.0, available host RAM was 27,930,160 kB, card1 GTT 303,763,456 bytes and memory PSI some avg10 0.00. The driver would run `c-glob` and `c-expr`, two samples each, sequentially, with low effort and 16,384 max tokens. It uses the current `suite.py` checker, including its restricted generated-code execution. Model sampling and configuration, sequential run conditions, and prior checker changes prevent a strictly controlled comparison with the historical results.

Exact attempt:

```sh
BATCH_SECONDS=500 python3 bench/resource-watchdog.py -- timeout 1100s python3 bench/qwen4-coding-followup-driver.py flint-40b-a2.5b@low > bench/qwen4-coding-followup-flint-watch-2026-12-05.log 2>&1
```

The watchdog polled at 0.5 seconds, with a 5 GiB MemAvailable floor, 10 GiB GTT ceiling and 10% memory PSI some avg10 ceiling. It recorded GTT 8.61 GiB, then 12.40 GiB, at which point it killed the command group and llama-swap and returned 125; that last sample had 15.20 GiB available and PSI some avg10 3.44%. The full log is retained. It is a reactive monitor, not an OOM guarantee: threshold overshoot was 2.40 GiB between samples. No JSONL checkpoint was created. Do not treat this as proof of which process caused the allocation or that Flint cannot run under other conditions.

After the abort, `docker start llama-swap` restored the service; `/health` returned OK and `/running` showed both persistent backends ready. No established 11434 clients were observed; host RAM was 28,096,768 kB available, GTT 303,763,456 bytes and PSI some avg10 1.61 (decaying). Docker health was initially `starting` despite the successful health endpoint and ready backends; a subsequent inspection reported `healthy`. No config, defaults, or existing benchmark records were changed by this continuation.

## Continuation

Investigate the unexpected load spike and current GPU/desktop activity before any further GPU use; do not simply raise the threshold or retry. Recheck service health, client exclusivity, card mapping, memory, GTT and PSI; the watchdog kills the entire llama-swap service on pressure or command failure. If safety and headroom are established, the retained driver supports bounded sequential Flint and GSQ runs, but a long request can exceed the remaining time and the hard timeout triggers a service kill. Check checkpoint integrity and finishes before resuming.

A genuine Pi coding benchmark additionally requires a separately secured agent execution environment and a restricted inference bridge. Existing bubblewrap is only for generated Python grading; it is explicitly not audited as a Pi-agent sandbox, has no multi-file filesystem quota, and has per-host-user process-limit limitations (`pi-adapter-progress-2026-12-05.md`). No Pi agent was executed against the host or this working tree. Design and test isolation and resource quotas before attempting it; compare identical coding repositories, tasks, budgets, tool access and independent tests, sequentially. Preserve the existing dirty worktree.
