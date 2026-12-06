# Matched Pi-adapter synthetic suite — 2026-12-05

The 16,384-token checkpoint is complete: 240 unique rows, the full Cartesian product of four model/effort labels, 30 standard tasks and two sample indexes. Each pair uses the same tasks, per-pair effort and sampling; Qwen uses `none`, Inkling `high`. Scores are checker means, with fractional code-test credit. These are stochastic matched task/sample comparisons, not matched random seeds or statistical guarantees.

| Model / effort | Math (14) | Logic (8) | Code (16) | Instruction (8) | Tools (10) | Long context (4) | Overall (60) | Mean wall s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Qwen base / none | 100% | 100% | 99.55% | 62.5% | 100% | 100% | 94.88% | 31.3 |
| Qwen Pi / none | 100% | 100% | 97.77% | 87.5% | 100% | 100% | 97.74% | 32.7 |
| Inkling base / high | 100% | 100% | 87.5% | 100% | 100% | 100% | 96.67% | 55.9 |
| Inkling Pi / high | 100% | 100% | 100% | 100% | 100% | 100% | 100% | 37.9 |

## Paired base versus Pi

Qwen Pi minus base is +2.86 percentage points. Of 60 matching keys Pi scored higher on two, equal on 57, and lower on one. On `i-sentences:0` and `i-swedish:1` Pi scored 1 versus base 0; on `c-glob:0` Pi scored 9/14 versus base 13/14. Both scored 0 on `i-sentences:1`. This is a small observed difference, not a causal demonstration.

Inkling Pi minus base is +3.33 points: higher on two keys, equal on 58, lower on none. Both differences are `c-expr` samples: base scored 0 on both, Pi 1 on both. Base sample 0 hit the 16,384-token cap, producing no code block; sample 1 stopped normally but passed 0/16 tests. The length result is a valid cap-limited outcome, not a request error. One task drives the difference; the cap and stochastic generation limit interpretation.

## Previous suite context

The previous comparison used low effort with the same cap and the same task/sample keys. Qwen base scored 98.33% then versus 94.88% now; paired current-versus-prior scores are higher on 1, equal on 55, lower on 4 keys. Inkling base scored 95.10% then versus 96.67% now; current is higher on 2, equal on 56, lower on 2. Previous Qwen and Inkling both had 54 stop and 6 tool-call finishes, no length finishes. The earlier summary also reports Qwen4 at 96.9%, but it is a separate model/run. Prior low versus current none/high effort, stochastic draws, run conditions, and grading/sandbox changes mean these are contextual observations, not controlled effort effects or a direct adapter comparison. The earlier 1,024-token exploratory checkpoint is separate and heavily truncated; do not combine it with these results.

## Execution, errors and limitations

All final checkpoint lines parse, match the expected keys, and have non-null finishes: 215 `stop`, 24 `tool_calls`, one `length`. Past attempts had a 300-second Qwen Pi request timeout and a later short bounded Inkling request timeout; watchdog killed the service on each command failure, it was restarted, and the interrupted requests were not checkpointed. Both outstanding keys were subsequently completed. These errors are distinct from the retained cap-limited Inkling result. During the final continuation, two sequential watchdog-wrapped commands exited 0 without reported pressure abort: nine Inkling Pi rows followed by the last Qwen base row, each with a 1,500-second hard timeout, 850-second between-request launch deadline and 1,800-second request timeout. The hard bound can still interrupt a long request; watchdog then stops the entire service. Per-request checkpoints persist completed graded work.

The watchdog reactively polls available host RAM, card1 GTT and memory PSI; it is not an OOM guarantee and can interrupt persistent services. Card1 mapped to AMD PCI 03:00.0; before this continuation available RAM was ~20.7 GiB, GTT ~3.52 GiB, PSI avg10 0, service healthy, no established 11434 clients and loaded slots idle. At finish health was OK, no established 11434 clients, available RAM ~24.5 GiB, GTT ~0.97 GiB, PSI avg10 0. No production defaults were changed in this continuation: pre/post hashes of suite.py, llama-swap/config.yaml and docker-compose.yaml match. The existing working tree already had unrelated/uncommitted changes; this does not assert equality with repository defaults.

Synthetic answer checks are not a Pi-agent benchmark. Generated Python was graded in a restricted bubblewrap environment, not a comprehensive security sandbox; network, filesystem and resource limits were applied. Both bases are quantized; adapter loading/generation does not verify adapter weight influence. Only two samples per task, checker limitations, ceiling effects, model/task selection, stochastic outputs and sequential run conditions prevent broad rankings or efficacy claims. Wall times include model loads and request overhead and are not controlled throughput measurements.
