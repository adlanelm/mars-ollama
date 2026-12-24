# Muse Glimmer 1.5: ISTA GSQ-RCO IQ3_S vs unsloth UD-IQ3_M — 2026-12-23

Question: ISTA-DASLab published GSQ-RCO builds of Glimmer 1.5 on 2026-12-23. Is `IQ3_S` a better fit than the current `UD-IQ3_M`, and how much context does its smaller VRAM footprint buy?

Both on llama-swap `v286-vulkan-b13642`, same route flags (`-ngl 99 --fit off -ot token_embd=CPU`, q8_0 K/V, `-c 131072`, Meta INT4 projector on CPU), one after the other under `ab-monitor.py`. Synthetic and public data only.

## Builds

| | unsloth `UD-IQ3_M` (route `glimmer-1.5-30b`) | ISTA `GSQ-RCO-IQ3_S` (route `glimmer-1.5-30b-ista`) |
|---|---|---|
| Repo @ revision | unsloth/Muse-Glimmer-1.5-30B-GGUF @`3fd47b68` | ISTA-DASLab/Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF @`910b6e20` |
| File size | 13.35 GB | 13.44 GB |
| Token embedding | Q4_K, 0.76 GB | BF16, 2.69 GB (kept in system RAM) |
| VRAM at 128k (whole card) | 14.06 GiB (14.37 peak in the hard set) | **12.34 GiB** |

## Results

| | UD-IQ3_M | ISTA IQ3_S |
|---|---:|---:|
| Hard set `@xhigh`, 12 tasks x 2, 32k cap | 24/24 | 24/24 |
| Thinking tokens per task | 5,858 | 5,805 |
| Wall s per task | 183.6 | 173.3 |
| Decode tok/s | 34.3 | 36.0 |
| Mean KLD vs Q8_0 | **0.041** | 0.083 |
| Median / 99% / 99.9% KLD | **0.016 / 0.42 / 1.36** | 0.029 / 0.97 / 2.64 |
| PPL vs Q8_0 (6.893) | **+2.6%** (7.069) | +5.3% (7.259) |
| Same top token as Q8_0 | **91.9%** | 89.0% |

KLD: `llama perplexity` on wikitext-2 test, `-c 512 --chunks 80` (~20k scored tokens), reference unsloth `Q8_0` (29.6 GB, `-ngl 22`), run inside the llama-swap container while llama-swap was paused.

ISTA's build drifts about twice as far from Q8_0 on general text, at every percentile. ISTA tuned the per-tensor allocation on task scores (reasoning, code), and on the hard set the two builds tie. The hard set (24 samples, all correct for both) cannot separate them.

## Context: ISTA IQ3_S at 384k and 448k

Test routes `glimmer-ista-384k-test` (`-c 393216`) and `glimmer-ista-448k-test` (`-c 458752`), otherwise identical. Probe: `bench/long-context-probe.py` (three facts at ~10/50/90% depth).

| Route | Fill | Recall | Prefill tok/s | Decode tok/s | Wall | VRAM (whole card) |
|---|---:|---:|---:|---:|---:|---:|
| 384k | 209,693 | 3/3 | 338 | 26.8 | 10.4 min | 14.4-14.8 GiB |
| 384k | 369,535 | 3/3 | 269 | 26.5 | 22.9 min | ~14.9 GiB, one 15.25 GiB sample at the end |
| 448k | — | not run | | | | 15.06 GiB right after load: over the 15 GiB ceiling, `ab-monitor.py` stopped the run |

- The KV cache plus buffers cost about 10.6 KiB per token in practice (12.34 GiB at 128k, ~14.9 GiB at 384k), more than the 8 KiB estimate.
- 384k fits but sits at the ceiling when filled. About 320k keeps ~0.5 GiB spare (estimate, not tested).
- 448k does not fit.
- Memory PSI stayed under 1.7% for the whole probe phase. Min available RAM was 24.0 GiB.

## Resources

- Hard sets: VRAM peak 14.37 GiB (UD-IQ3_M) and 12.35 GiB (ISTA). PSI 8.3% while loading only. Min available RAM 21.5 GiB.
- Loading the 30 GB Q8_0 reference for KLD held PSI at up to 28% for ~30 s (01:20:44-01:21:14), just under the monitor's stop rule. This is a one-off cost of the measurement.

## Conclusion

- At 128k, UD-IQ3_M is the better build: half the KLD, same hard-set score, ~5% slower.
- ISTA IQ3_S is worth it only for long context: 128k → ~320-384k on the GPU with recall 3/3 at 370k, at the cost of twice the drift on general text.
- Qwen4 already serves 384k at 49 tok/s decode, so the long-context case is covered without it.

## Limitations

One KLD corpus (English Wikipedia, short 512-token windows). The hard set is small and saturated (both 24/24). One recall probe per size, synthetic text. No agent sessions on either build. 320k is an estimate.

## Reproduce

`~/llm/bench-runs/glimmer-ista-2026-12-23/`: `run.sh` (smoke + hard set), `kld.sh` (KLD, pauses llama-swap), `followup.sh` (KLD then the context probes). Raw logs and `resources*.jsonl` are in the same folder.
