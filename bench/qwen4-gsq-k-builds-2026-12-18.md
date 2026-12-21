# Qwen4 GSQ K builds (Q3_K, Q4_K_S) vs Q4 and IQ3_XXS — 2026-12-18

Question: which GSQ build matches the unsloth UD-Q4_K_XL route (`qwen4`) on code? The model card (ISTA-DASLab, `xhigh` effort, BF16 n-gram) puts IQ3_XXS, Q3_K and Q4_K_S at base-model level on LiveCodeBench v6 and DeepSWE. Here: the same tests as `qwen4-ab-2026-12-18.md` and `agents-qwen4-2026-12-18.md`, run on the two K builds.

Setup: `ISTA-DASLab/Qwen4-35B-A3B-GSQ-RCO-GGUF` @ 38e9fe26, pinned as `qwen4-gsq-q3-k` and `qwen4-gsq-q4-k-s`; Q8_0 n-gram table and BF16 projector shared with the IQ3_XXS route. Test routes `qwen4-gsq-q3k-test` and `qwen4-gsq-q4ks-test` use the GSQ route's flags at `-c 131072`. llama-swap v283-vulkan-b13326. Q4 and IQ3_XXS figures are from the earlier runs the same day (Q4 and IQ3_XXS raw suite rows were in a session scratchpad that no longer exists; figures are copied from the earlier records).

## Results

| | Q4 UD-Q4_K_XL (`qwen4`) | GSQ IQ3_XXS (`-gsq-384k`) | GSQ Q3_K | GSQ Q4_K_S |
|---|---:|---:|---:|---:|
| Model file (GB) | 24.7 | 15.5 | 16.6 | 20.9 |
| `--n-cpu-moe` / context | `-ngl 16` / 128k | 38 / 384k | 38 / 128k | **30** / 128k |
| Suite overall (60 samples, `@low`) | 97% | 95% | **98%** | 97% |
| Math / Logic | 86 / 100% | 93 / 88% | 100 / 100% | 100 / 100% |
| Code (16 samples) | **100%** | 95% | 93% | 87% |
| Instruct / Tools / Long ctx | 100% | 100% | 100% | 100% |
| Thinking tokens per task | 384 | 648 | 628 | 446 |
| Decode tok/s (suite mean) | 29.4 | 36.3 | 45.5 | **46.8** |
| Wall s per task | 28.7 | 33.6 | 26.4 | **21.4** |
| Multi-turn tools / vision / tool call | 4/4, ok, ok | 4/4, ok, ok | 4/4, ok, ok | 4/4, ok, ok |
| Pi code task (hidden tests) | 8/8 | 8/8 | 8/8 (38 s) | 8/8 (35 s) |
| OpenCode code task (hidden tests) | 8/8 | 8/8 | 8/8 (119 s) | 8/8 (118 s) |
| Search via SearXNG (Pi / OpenCode) | yes / no (webfetch) | yes / yes | yes / yes | yes / yes |

Code losses:
- Q4: none.
- IQ3_XXS: `c-expr` s0 5/16, `c-glob` s0 13/14.
- Q3_K: `c-expr` s0 5/16, `c-glob` s0 13/14, `c-glob` s1 9/14.
- Q4_K_S: `c-topo` s0 3/7, `c-glob` s0 crashed (0), `c-glob` s1 10/14, `c-roman` s1 14/17.

`c-glob` is lost by every GSQ build and by none of the Q4 samples. With two samples per task the per-category differences are a few samples each, so none of the code differences between builds is established; the model card's benchmarks (much larger, `xhigh`) show no difference either.

## Resources

| | Q3_K phase | Q4_K_S phase (`--n-cpu-moe 30`) |
|---|---:|---:|
| Peak VRAM | 13.70 GiB | 13.72 GiB |
| Peak GTT | 5.0 GiB | 5.0 GiB |
| Min available RAM | 20.4 GiB | 20.4 GiB |
| Peak memory PSI full avg10 | 4.4% | 4.3% |
| Swap used | 2.9 → 3.6 GiB | 3.4 → 4.1 GiB |

Q4_K_S at `--n-cpu-moe 38` (the GSQ route's setting) loaded at 7.7 GiB VRAM, then held memory PSI at 21–24% for more than 30 s during the first suite requests with 25 GiB available: CPU-side experts plus the n-gram table were paged from disk. `ab-monitor.py` stopped it before any row was written. Moving 8 more expert layers to the GPU (`--n-cpu-moe 30`) fixed it. Q3_K at 38 stayed below 4.4%.

## Conclusion

- No GSQ build is measurably better than Q4 on code in these tests; Q4 lost no code samples, every GSQ build lost a few (mostly the same task). The model card's larger benchmarks say they are all at base-model level.
- The K builds are much faster here: about 46 tok/s decode vs 36 (IQ3_XXS) and 29 (Q4), the expected effect of scalar K types on CPU-side experts. Q4_K_S also thinks less, so it has the lowest time per task.
- Q3_K: best overall suite score, light on memory at the same placement as IQ3_XXS, 1.1 GB bigger than IQ3_XXS. Its 384k behaviour: see [qwen4-gsq-q3k-384k-2026-12-19.md](qwen4-gsq-q3k-384k-2026-12-19.md).
- Q4_K_S: needs `--n-cpu-moe 30` here; at 384k the extra KV would compete with those GPU expert layers (untested).

## Limitations

Two suite samples per task, one agent sample per cell, low reasoning effort, Q8_0 n-gram table. No filled long-context runs on the K builds.

## Reproduce

Run script and raw outputs: `~/llm/bench-runs/gsq-k-2026-12-18/` (`run.sh`, `suite.jsonl`, logs, `agents/`, `resources-*.jsonl`).
```
python3 bench/suite.py report ~/llm/bench-runs/gsq-k-2026-12-18/suite.jsonl --current qwen4-gsq-q3k-test@low --candidates qwen4-gsq-q4ks-test@low
OUT=~/llm/bench-runs/gsq-k-2026-12-18/agents python3 bench/agent-ab/grade.py
```
