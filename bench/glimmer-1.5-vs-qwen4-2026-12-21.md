# Muse Glimmer 1.5 30B vs Qwen4 (GSQ Q3_K) — 2026-12-21

Question: Meta released Muse Glimmer 1.5 on 2026-12-18. Which build fits this machine, and how does it compare with the one Qwen4 route we kept?

## Build choice

Glimmer 1.5 is **dense** (~29.6B with vision; 52 layers, 13 full-attention + 39 sliding-window at 2048; 2 KV heads x 128). Every token reads every layer, so any CPU offload costs decode speed directly (unlike Qwen4's 3B-active MoE). The budget is the 15 GiB VRAM ceiling minus ~0.95 GiB idle (desktop + reranker).

- Meta's official QAT INT4 (`meta-models/...-INT4-Q4_K.gguf`, 15.69 GB) and unsloth's QAT-derived UD-Q4_K_XL (15.69 GB) do not fit fully with any useful context. Not tested.
- unsloth UD-Q3_K_XL (14.12 GB) leaves no room for 128k KV plus compute buffers (estimate). Not tested.
- **Chosen: unsloth `UD-IQ3_M` (13.35 GB)**, the best of unsloth's builds by its KLD table (0.0545 vs BF16) that fits on the GPU with 128k context. Pinned as `glimmer-1.5-30b` @`3fd47b68`, with the 1.66 GB INT4 (QAT) projector `mmproj-...-Q4_K_M.gguf` on the CPU.
- Route `glimmer-1.5-30b`: `-ngl 99 --fit off -ot token_embd=CPU` (202k-vocab embedding is a lookup), q8_0 K/V, `-c 131072`, one slot, no draft model (DFlash2 draft does not fit). Sampling from the model card: temp 1.0, top_p 0.95, top_k 64.

Image input for Glimmer 1.5 needs llama.cpp with PR #35153 (merged 2026-12-18), so llama-swap moved from `v283-vulkan-b13326` to **`v285-vulkan-b13559`**. Qwen4 was re-run on the new build for this comparison.

## Results

Same tests as [qwen4-ab-2026-12-18.md](qwen4-ab-2026-12-18.md) and [agents-qwen4-2026-12-18.md](agents-qwen4-2026-12-18.md), plus one filled-context recall probe. Both models on llama-swap v285-vulkan-b13559, one after the other. Synthetic data only.

| | Glimmer 1.5 UD-IQ3_M | Qwen4 GSQ Q3_K (`qwen4`) |
|---|---:|---:|
| Configured context | 131072 | 393216 |
| Suite overall, 30 tasks x 2, `@low` | 97% | **100%** |
| Math / Logic / Code | 93 / 100 / 94% | 100 / 100 / 99% |
| Instruction / Tools / Long context | 100 / 100 / 100% | 100 / 100 / 100% |
| Thinking tokens per task | **184** | 393 |
| Wall s per task | **13.3** | 20.5 |
| Decode tok/s (suite mean) | 34.6 | **49.5** |
| Multi-turn tools | 4/4 | 4/4 |
| Vision (table, shape, colour) / tool call | correct / correct | correct / correct |
| Pi code fix (8 hidden tests) / search | 8/8 in 40 s / SearXNG, 17 s | 8/8 in 46 s / SearXNG, 8 s |
| OpenCode code fix / search | 8/8 in 128 s / SearXNG, 65 s | 8/8 in 101 s / SearXNG, 71 s |
| 105k-token recall (3 facts) | 3/3; prefill 418, decode 31.3 tok/s | 3/3; prefill 348, decode 46.4 tok/s |
| Peak VRAM | 14.30 GiB | 13.43 GiB |

Lost samples: Glimmer `m-digits` s0 (0), `c-expr` s1 (1/16 tests). Qwen4 `c-topo` s1 (6/7 tests).

Qwen4 on b13559 scored higher and decoded faster than on b13326 the day before (98%, 45.5 tok/s, 628 thinking tokens per task; [qwen4-gsq-k-builds-2026-12-18.md](qwen4-gsq-k-builds-2026-12-18.md)). With 2 samples per task, part of that is noise; the build change is the only config difference.

## Hard set at `xhigh`

Follow-up the same night: the 12-task hard set (5 math, 3 logic, 4 code with hidden tests), 2 samples each, `reasoning_effort=xhigh` (Glimmer's default and the level Meta's benchmarks use), 32,768-token output cap. Glimmer 21:38-22:52, Qwen4 22:55-00:26, same build, under `ab-monitor.py`.

| | Glimmer 1.5 UD-IQ3_M | Qwen4 GSQ Q3_K |
|---|---:|---:|
| Overall (24 samples) | **100%** (24/24) | 94% (21/24 full marks) |
| Math / Logic / Code | **100 / 100 / 100%** | 90 / 100 / 95% |
| Thinking tokens per task (mean) | **5,880** | 10,268 |
| Longest thinking | 14,963 | 32,768 (cap hit, no answer) |
| Wall s per task | **183** | 228 |
| Total time | **73 min** | 91 min |
| Decode tok/s | 34.3 | **49.5** |
| Peak VRAM | 14.36 GiB | 11.43 GiB |

Qwen4 lost: `hm-noadj` s1 (thought to the cap without answering; s0 solved it in 5.7k tokens), `hc-semver` s1 (35/38 tests), `hc-kperm` s1 (10/15 tests). Its first sample of every task was correct; the losses are all in the second sample.

At `xhigh` the ranking flips: Glimmer thinks less, finishes sooner despite decoding 30% slower, and loses nothing. Qwen4's longer thinking at `xhigh` adds variance (one runaway, two partial code answers) rather than accuracy.

**2026-12-23:** llama-swap moved to `v286-vulkan-b13642` (adds the Glimmer chat parser, PR #35283, and Vulkan mul_mat/get_rows changes). Smoke test only (vision table + shape, one tool call): both models correct, peak VRAM 14.06 GiB, PSI full max 4.4%. The suite was not re-run on b13642.

## Resources

- Glimmer phase: VRAM peak 14.30 GiB at 128k (0.7 GiB under the ceiling), memory PSI max 1.8%, min available RAM 20.3 GiB.
- Qwen4 phase: VRAM 13.43 GiB, PSI max 2.1%, min available 20.4 GiB.
- **Switching from Glimmer to Qwen4**: the first Qwen4 request after Glimmer held memory PSI at 12-20% for more than 30 s while Qwen4's lazily mapped weights were read back from disk (Glimmer's files had displaced them from the page cache). `ab-monitor.py` stopped the run; it was resumed once PSI fell below 1%, and the suite resumed where it stopped. Keeping both models means this cost on every swap.
- GTT peaked at ~5.0 GiB during the agent runs (both models).
- `xhigh` run: both phases PSI ~0% after load (Glimmer 11% for ~15 s while loading), min available RAM 24.2 GiB, GTT < 0.4 GiB. The second Glimmer-to-Qwen4 switch again held PSI at 20-30% during the 2 min 47 s Qwen4 load; the run started after it fell below 1%.

## Conclusion

- At `low` effort (below), Glimmer does not beat Qwen4. At `xhigh` on the hard set it does: 24/24 vs 21/24, with fewer thinking tokens and less wall time. Which model is better here depends on the effort level the client sends.
- On the `low` tests Glimmer does not beat Qwen4: lower suite score (97 vs 100%), slower decode (35 vs 50 tok/s), and a third of the context (128k, VRAM-bound) vs 384k.
- Glimmer thinks half as much at `low` effort, so its time per task is lower, and its prefill is faster.
- Meta's published agentic and coding benchmarks (DeepSWE 74.1 vs 63.0, Terminal-Bench 34.9 vs 21.2, at `xhigh` and full precision) favour Glimmer clearly. The `low` tests are too easy to show that; the `xhigh` hard set points the same way, but at 24 samples it is too small to confirm it, and our build is a 3-bit quant of a dense model; a 3-bit build may lose more of that than Qwen4's MoE quant does.

## Limitations

Two samples per suite task; `low` reasoning for the full suite and `xhigh` only for the 12-task hard set (no instruction, tool or long-context tasks at `xhigh`); one sample per agent task, one recall probe. No long agent sessions, no real long documents, no video. Glimmer's QAT INT4 was not tested because it does not fit on the GPU.

## Reproduce

`~/llm/bench-runs/glimmer-2026-12-21/run.sh` (driver: `go.sh`); raw suite, multi-turn, smoke, agent, probe and resource logs in the same folder. `xhigh` hard set: `~/llm/bench-runs/glimmer-xhigh-2026-12-21/run.sh` (`MODEL=... go.sh`), report with `python3 bench/suite.py report hard.jsonl --current qwen4-35b-a3b@xhigh --candidates glimmer-1.5-30b@xhigh`.
