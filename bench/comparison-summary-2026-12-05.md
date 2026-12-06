# Three-model comparison — 2026-12-05

The existing standard synthetic suite has 30 tasks in six categories, two samples per task, with `reasoning_effort=low` and a 16,384-token output cap. Each model has 60 unique rows covering the same task/sample/category keys. Scores are mean checker scores; code tasks can receive fractional credit for passing a subset of tests. These are sample means, not statistical guarantees.

| Model | Math (14) | Logic (8) | Code (16) | Instruction (8) | Tools (10) | Long context (4) | Overall (60) | Mean wall s/sample |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Qwen3.8 27B | 92.9% | 100% | 100% | 100% | 100% | 100% | 98.3% | 45.9 |
| Qwen4 35B A3B | 100% | 100% | 88.3% | 100% | 100% | 100% | 96.9% | 56.5 |
| Inkling 2 Mini | 92.9% | 100% | 87.9% | 100% | 100% | 100% | 95.1% | 24.2 |

Qwen3.8 scored highest on this set; Inkling had the lowest mean observed wall time. Differences are based on only two samples per task and should not be treated as a general ranking. Wall times include request and inference effects and are not a controlled throughput benchmark; Qwen4 was run separately. No production default change is implied.

## Non-perfect samples

- Qwen3.8: `m-digits` sample 1 (0).
- Qwen4: `c-glob` sample 0 (0; hit output limit), `c-expr` sample 1 (2/16 tests).
- Inkling: `m-tank` sample 0 (0), `c-duration` sample 1 (0/14 tests), `c-expr` sample 1 (1/16 tests).

## Data and execution notes

- Inkling ran in batches capped at 300 seconds; timed-out work was resumed without duplicate keys.
- Monitoring thresholds were available RAM below 4 GiB, GTT above 92%, or 10-second full memory PSI above 5. No pressure stop occurred during the resumed run.
- Checks are the suite's scripted checks, including execution of model-generated code in isolated Python processes, not comprehensive correctness or security assessments. The suite, sampling, model configuration, and machine load constrain generalization.
