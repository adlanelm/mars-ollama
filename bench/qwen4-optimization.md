# Qwen4 optimization probes — 2026-12-05

## Scope and method

Sequential, isolated throwaway `llama-server` containers; no production configuration changed. RX 7800 XT, 15.984 GiB reported VRAM; image `ghcr.io/mostlygeek/llama-swap:v279-vulkan-b12973`, UD-Q4_K_XL shards. Existing production CPU embedding server and GPU reranker were resident; the latter means VRAM totals include other GPU use and concurrent production traffic could affect results. No attempt was made to interrupt production. The probe did not exercise vision, production's two slots, MoE cache, mmap behavior after swaps, or actual 64k-token input.

Each probe reserved `-c 65536`, one slot, eight CPU threads, `--fit off`, q8_0 K/V, flash attention on, mmap/lazy engram with `-ot per_layer_token_embd=CPU`, prompt cache disabled, 20 GiB container limit with no container swap. Same request every time: 1,274 prompt tokens describing repeated transaction-design requirements, deterministic temperature 0, thinking disabled, 160 generated tokens. All completions reached the length limit; timings below come from the API, not total wall time. One sample per row except as indicated; warm OS cache and shared system activity make these indicative, not a statistical benchmark.

`python3 bench/resource-watchdog.py --container qwen4-opt-probe -- python3 bench/qwen4-optimization-driver.py NGL 65536 BATCH UBATCH yes|no` runs one probe. Watchdog checks every 0.5 s, aborts below 5 GiB MemAvailable, above 10 GiB GTT, or above 10% memory PSI, or on monitoring failure; it kills the probe container, not production. After any abort, manually remove the stopped container with `docker rm -f qwen4-opt-probe`. **The watchdog does not monitor dedicated VRAM**; add a fail-closed VRAM guard with reserve before further high-offload work. The memory limits are safety boundaries, not proof the system is safe under another workload. Original per-run logs are in `/tmp/qwen-opt-{16,24,b512,mtp,mtp2,16-mtp,16-b512}.log` (ephemeral).

## Results

Memory columns are minimum host MemAvailable and maximum GTT sampled by the watchdog; Docker is the near-end container memory snapshot, not a peak, and VRAM is system-wide near-end snapshot, not a peak. Mapped file pages and GPU allocations are not fully represented by container memory.

| GPU layers | batch / ubatch | MTP | Prompt tok/s | Decode tok/s | Min available GiB | Max GTT GiB | Docker snapshot | VRAM GiB |
|---:|---:|:---:|---:|---:|---:|---:|---:|---:|
| 16 | 128 / 64 | no | 71.24 | 17.37 | 26.16 | 0.35 | 976 MiB | not captured |
| 24 | 128 / 64 | no | 97.30 | 21.53 | 26.35 | 0.36 | 802 MiB | not captured |
| 24 | 512 / 512 | no | 321.29 | 21.14 | 26.29 | 0.37 | 812 MiB | not captured |
| 24 | 512 / 512 | yes | 293.05 | 30.39 | 25.92 | 0.74 | 866 MiB | not captured |
| 24 | 512 / 512 | yes, repeat | 254.45 | 30.14 | 25.57 | 0.95 | 872 MiB | 15.977 / 15.984 |
| 16 | 512 / 512 | yes | 236.03 | 25.74 | 25.84 | 0.45 | 1.02 GiB | 11.878 / 15.984 |
| 16 | 512 / 512 | no | 249.54 | 16.86 | 25.96 | 0.36 | 986 MiB | 10.841 / 15.984 |

Server confirmed 16/42 and 24/42 layers offloaded in the later logged runs. MTP is supported: `--spec-type draft-mtp --spec-draft-n-max 2` produced 88/141 accepted drafts at 16 layers, and 87/142 at 24 layers. At 16 layers, this sample increased decode by ~53% while prompt throughput fell ~5%; at 24 layers, decode increased ~44% while prompt throughput fell ~9–21%. Outputs were relevant but cut off at 160 tokens; this is not a quality or correctness test.

The 24-layer MTP repeat used essentially all VRAM (about 8 MiB remaining system-wide). This did **not** trigger the host/GTT/PSI watchdog, whose thresholds remained unbreached, but is inadequate operating headroom. No further offload escalation was attempted. The initial prior 16-layer probe in `/tmp/qwen4-gpu16-watch.log` was only 4,096 context, 37 input/73 output tokens, f16 KV and `--fit on`, and reported 41.06 prompt / 19.12 decode tok/s; it is not directly comparable.

## Recommendation and remaining work

For a **controlled next experiment only**, 16 layers, 64k reserved context, batch/ubatch 512, and MTP depth 2 is the best measured candidate: it has a meaningful decode gain with about 4.1 GiB system-wide VRAM headroom at the snapshot. It is not yet a production recommendation: one short prompt, no full-context fill or sustained load, no parallel slots, vision, model swaps, MTP correctness/quality evaluation, or workload contention testing. The 24-layer MTP configuration is **not viable as a safe production recommendation** given measured VRAM exhaustion; even 24 without MTP needs independent VRAM measurement and headroom validation. Add VRAM monitoring and reserve first; then test longer and varied prompts, real 64k occupancy, concurrency, swaps and repeated timing/quality, stopping at any safety threshold. No configuration or production service changes were made.

## MoE VRAM cache follow-up — 128k reservation

Sequential throwaway probes only; no production configuration changed. Same image, model, 16 GPU layers, q8_0 KV, MTP depth 2, batch/ubatch 512, mmap/lazy engram and 8 threads as above, but `-c 131072`. This is production-*representative*, not production-identical: one slot, no vision, no unified KV, no prompt cache, and only 1,274 input tokens, not 128k occupancy. Existing services remained running. No other GPU jobs were intentionally started. Two 512-token deterministic-temperature design-review generations per container (first and warm repeat), plus a short arithmetic check. Temperature zero does not establish bitwise determinism. API token/s excludes startup, and all reviews hit the output limit; they discussed relevant failure modes but are not a full correctness evaluation.

The existing driver and watchdog were copied to `/tmp` and extended for cache arguments, repeated requests, and 0.5 s system-wide VRAM and model process VmSwap sampling. Fail closed below 1 GiB VRAM free, below 5 GiB MemAvailable, above 10 GiB GTT, above 10% memory PSI some avg10, above 1 GiB model VmSwap, or monitor failure. Container is limited to 20 GiB RAM with no container swap; moderate *background* host swap was permitted. No thresholds were breached. Sampling can miss transient peaks; the experiment does not establish safety with competing workloads. Logs and temporary scripts are `/tmp/qwen-cache-{driver-long.py,cpu-driver-long.py,watch.py,long-0.log,long-256.log,long-512.log,cpu-long-0.log,cpu-long-512.log}` and are ephemeral.

| Expert placement | Requested cache MiB | Cache status from log | Prompt tok/s first / repeat | Decode tok/s first / repeat | Min available GiB | Max GTT GiB | Min VRAM headroom GiB | Max model VmSwap GiB |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| Default 16-layer split | 0 | disabled by request | 242.93 / 288.57 | 24.76 / 25.50 | 24.78 | 0.45 | 3.334 | 0 |
| Default 16-layer split | 256 | disabled by server | 243.16 / 288.28 | 25.31 / 26.24 | 24.84 | 0.45 | 3.334 | 0 |
| Default 16-layer split | 512 | disabled by server | 243.14 / 289.41 | 25.35 / 26.26 | 24.85 | 0.45 | 3.334 | 0 |
| `--n-cpu-moe 40` | 0 | disabled by request | 184.62 / 208.68 | 22.63 / 21.65 | 24.86 | 0.46 | 11.047 | 0 |
| `--n-cpu-moe 40` | 512 | **enabled**, 511.51 MiB | 180.40 / 203.20 | 17.24 / 17.43 | 24.80 | 0.46 | 10.542 | 0 |

All rows returned the correct arithmetic result, 270; this one simple check is not sufficient to establish generation correctness or MTP equivalence. Server logs confirmed 16/42 layers offloaded. On the default split both nonzero cache runs explicitly warned `no layer has all of its experts in host memory, MoE cache is disabled`; the small timing differences are not evidence of caching or acceleration. The separate CPU override forced the first 40 layers' MoE weights to CPU and enabled a 511.51 MiB cache for 7868 MiB host experts, with 0% cache misses assigned to CPU. In this limited comparison it **slowed** decoding compared with the same override and cache off, and both were slower than the default split; changing placement is a separate experimental variable, not a pure cache-size comparison with the default. Do not enable this cache or alter defaults on these results. Longer diverse workloads, reproducible seeds, real context occupancy, quality checks, two slots, vision, load contention and swap behavior remain untested.

## Filled 128k reservation offload comparison — 2026-12-06

**Recommendation: keep the already-applied `-ngl 16 --fit off -b 512 -ub 512`, MTP depth 2, one slot, q8_0 KV, mmap/lazy engram, CPU vision projector, `-c 131072`.** At ~105k actual prompt tokens, 18 layers was 6.9% faster at prefill but only 2.2% faster at decode, while consuming another 1.21 GiB of VRAM. Its 14.09 GiB system peak leaves less than 1 GiB below our 15 GiB safety ceiling, before near-full context, images, competing GPU work and sampling gaps. The more balanced 16-layer setting has 2.12 GiB below that ceiling. 12 layers was slower; 20 hit the ceiling. This is the best **measured practical tradeoff**, not proof of global optimality or safe concurrent/vision use. No config restart/change was needed because this exact setting was already applied.

Sequential disposable containers, production auxiliaries resident, same image/model/flags as configuration including loaded CPU mmproj, text only. Each cold request used the same repeated-filler archive with a middle marker, 104929 actual input tokens, temperature 0, 256 output token cap, and no prompt cache. Existing 128k-reservation short-prompt batch comparisons above support 512/512, but no new long-context batch sweep was done. One sample per row; timings are API values; host-wide resources sampled at 0.5 s, and swap traffic comes from system-wide vmstat, not attribution to the model. Max 10s is the largest rolling sampled aggregate swap-in + swap-out, not a steady-state rate. Model process VmSwap is sampled, not mapped file residency. Limits: 8 GiB available floor, 15 GiB VRAM, 10 GiB GTT; abort model VmSwap >512 MiB or >64 MiB/10s growth together with <12 GiB available or >5% PSI; abort >1 GiB global traffic in approximately 10s; PSI >10%; production POST/new model; 1100 s per probe. A startup burst of moderate host swap was allowed. There is no GPU reservation and sampling can miss spikes.

| GPU layers | Prompt tok/s | Decode tok/s / output tokens | Marker and response | Peak VRAM / GTT GiB | Min available GiB | Model VmSwap peak MiB | System swap in / out MiB; max 10s MiB |
|---:|---:|---:|---|---:|---:|---:|---:|
| 12 | 290.75 | 13.51 / 253 | marker correct; completion | 10.291 / 0.401 | 23.948 | 0 | 49.8 / 163.1; 50.9 |
| 16 | 329.34 | 16.15 / 250 | marker correct; completion | 12.880 / 0.447 | 24.126 | 0 | 80.0 / 166.6; 113.5 |
| 18 | 351.96 | 16.51 / 227 | marker correct; completion | 14.092 / 0.406 | 24.084 | 0 | 16.5 / 143.6; 24.5 |
| 20 | — | — | stopped during prefill | **15.022** / 0.405 | 24.500 | 0 | 0.8 / 78.4; 74.6 |

20 exceeded the threshold between samples and was killed and removed, not a successful measurement. The 12/16 answers incorrectly placed the marker two-thirds through the text (it was halfway); all answers correctly retrieved the exact marker, but this is not robust long-context correctness. All three produced somewhat ungrammatical answers and inferred more than the filler warranted. Cold cache state and background swapping differ; these samples are not statistically independent. For near-full practical Pi outcomes and prior limitations see `bench/context-max-2026-12-05.md`. In particular, Pi's estimate can clamp output to one token. A fixed `samplingParams` override bypasses protection and is **not safe generally**; no misleading context-window override or unsafe budget hack was applied. A production fix needs actual tokenizer/template/tools-aware accounting before sending.

Resume/checkpoint: `python3 bench/qwen4-filled-sweep.py qwen4 131072 16 > bench/qwen4-sweep-logs/ngl-16-repeat.log 2>&1`; choose 12/16/18 for lower-risk comparisons, do not repeat 20 without changing the resource envelope. The runner always removes its named container on normal exit; if externally terminated use `docker rm -f context-max-probe`. Sequential batch was under 25 minutes, with per-run persistent runner and server logs in `bench/qwen4-sweep-logs/`. Before each future run check `/running`, available memory, swap activity and GPU use; stop on a guard failure. MTP decoding, full 131072 occupancy, images, realistic diverse documents, load contention and sustained long workloads remain insufficiently tested.
