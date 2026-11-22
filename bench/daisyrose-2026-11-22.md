# DaisyRose-27B vs qwen3.8-27b, 2026-11-22

Candidate: `RadixArk/DaisyRose-27B-GGUF` Q3_K_XL (13.22 GB), RadixArk's RL finetune of Qwen3.8-27B on long-horizon agent
tasks (same architecture, tokenizer, template, vision; Apache-2.0; released 2026-11-18). Baseline: `qwen3.8-27b` UD-Q3_K_XL
(13.15 GB). Both on llama-swap v275-vulkan-b12627 with qwen3.8-27b's production flags and sampling (`daisyrose-27b` trial entry).
Result: **a tie on our suite. qwen3.8-27b stays; DaisyRose is not faster and not measurably better here.**

## model-ab.sh (6 prompts, greedy 400 tok, then sampled up to 16k)

| | tg | pp (tok/s) | peak VRAM | sampled thinking (6 prompts) | answers |
|---|---|---|---|---|---|
| DaisyRose | 28.2 tok/s | 112-210 | 14.97 GiB | 7,659 tok | 6/6 |
| qwen3.8 | 32.4 tok/s | 116-221 | 14.99 GiB | 12,500 tok | 6/6 |

DaisyRose decodes 13% slower at the same file size (RadixArk's tensor-type mix; bartowski quants untested). The thinking
difference is one long answer (Unity prompt: 6.8k vs 11.5k tokens), one sample.

## bench/suite.py (30 tasks x 2 samples, 16k max tokens), same build and harness

| model | math | logic | code | instruct | tools | longctx | overall | think tok/task | s/task | tok/s | truncated |
|---|---|---|---|---|---|---|---|---|---|---|---|
| qwen3.8-27b@low | 93% | 100% | 100% | 100% | 100% | 100% | **98%** | 1078 | 46.2 | 32.3 | 0/60 |
| qwen3.8-27b@medium | 93% | 100% | 99% | 100% | 100% | 100% | **98%** | 1240 | 51.2 | 32.3 | 0/60 |
| daisyrose-27b@low (candidate) | 93% | 100% | 99% | 100% | 100% | 100% | **98%** | 845 | 44.7 | 28.1 | 0/60 |
| daisyrose-27b@medium (candidate) | 100% | 100% | 100% | 100% | 100% | 100% | **100%** | 1261 | 60.4 | 28.1 | 0/60 |

Closest current model = smallest mean absolute difference of the per-category scores.

| candidate | closest current | distance | overall | think tok/task | s/task | tok/s |
|---|---|---|---|---|---|---|
| daisyrose-27b@low | qwen3.8-27b@medium | 0.00 | 98% vs 98% | 845 vs 1240 | 44.7 vs 51.2 | 28.1 vs 32.3 |
| daisyrose-27b@medium | qwen3.8-27b@low | 0.01 | 100% vs 98% | 1261 vs 1078 | 60.4 vs 46.2 | 28.1 vs 32.3 |

- Misses. DaisyRose: m-weekday (low, s0), c-glob 13/14 and 12/14 (low). qwen3.8: m-digits at low and medium (s0), c-expr 13/16 (medium).
  One task (m-digits) is the whole math gap at medium; at 2 samples this is noise.
- DaisyRose at low thinks 22% less than qwen3.8 at low (845 vs 1,078 tokens), which offsets its slower decode: 44.7 vs 46.2 s/task.
  At medium it is slower per task (60.4 vs 51.2 s) for the one extra solved task.
- Both models sometimes add a second usage/assert code block after the implementation although the prompt asks for one
  (DaisyRose 8/60 code answers, qwen3.8 3/60). Until dbebca4 the harness ran the last block and scored these 0
  ("harness: IndexError"); DaisyRose's first run lost 8 tasks to it. Rescored from the saved answers (`suite.py rescore`).
- Vision and tool calls (bench/smoke.sh) work on the trial entry.

The suite is saturated (98-100% for all four), so it cannot show the agentic gains RadixArk reports (Terminal Bench, SWE).
The hard set (`--set hard`, 12 tasks, ~10-14 h per sample) or real pi sessions would be the next discriminator.
