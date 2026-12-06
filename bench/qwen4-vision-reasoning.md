# Qwen4 vision and long-document reasoning — 2026-12-06

## Setup

Four requests ran sequentially, with one active Qwen4 request at a time, via `http://127.0.0.1:11434/v1/chat/completions`. This was the existing `qwen4-35b-a3b` production llama-swap entry: 16 GPU layers, 131072 context, one slot, q8_0 KV, mmap/lazy engram, CPU-offloaded vision projector, MTP. Server log explicitly reported loading `/models/unsloth/Qwen4-35B-A3B-GGUF/mmproj-F16.gguf`; images were passed as base64 `image_url` parts, not described in the prompt. `temperature: 0`, `enable_thinking: false`, `cache_prompt: false`; outputs ended normally. No defaults were modified. The existing background BGE reranker and CPU embedder remained loaded; no other GPU workload was intentionally launched. Direct API was used, not Pi: previous Pi long-input budgeting issues are documented in `bench/context-max-2026-12-05.md`; no metadata spoof or Pi configuration override was used here.

## Vision

PIL-generated, clean 1000x650 images, independent known pixel values, one question each. Prompt tokens include image tokens as reported by server. Ground truth was specified by fixture construction, not inferred from model responses.

| Fixture and question | Expected | Observed | Prompt / completion tokens | Elapsed |
|---|---|---|---:|---:|
| Table: Alder 12/18, Birch 25/14, Cedar 9/21 (Monday/Tuesday); largest Tuesday and total Monday | Cedar 21; 46 | Cedar 21; 46 — pass | 670 / 167 | 27.72 s, including cold load |
| Bar chart: Red 20, Blue 40, Green 30; leader and difference from Red | Blue; 20 | Blue; 20 — pass | 667 / 125 | 11.15 s |
| Flowchart: Receive → Inspect; Inspect pass → Approve, fail → Reject | Approve; Reject | Approve; Reject — pass | 667 / 116 | 11.04 s |

All responses returned `finish_reason: stop`, HTTP 200; server logged `truncated = 0`. These are three simple synthetic cases, not a broad vision accuracy benchmark.

## Long-document reasoning

The existing approximately 1200-entry synthetic operations archive was used as distractor text; its four prior incident facts were replaced at their distributed positions with independently specified library inventory facts. The archive is repetitive, and routine operations entries are unrelated; the question explicitly restricted calculation to the four CASE FACT statements. The facts were: initial red 80 / blue 50; loaned red 15 / blue 8; returned red 7 / blue 3; transferred away red 6 with no other movement. Independently calculated answer: **red 66, blue 45, total 111, difference 21**. This requires retrieving information from four separated points and combining changes, not merely repeating a marker.

The model explicitly listed all four facts and showed `80 - 15 + 7 - 6 = 66`, `50 - 8 + 3 = 45`, `66 + 45 = 111`, and `66 - 45 = 21`: **pass**. Actual server usage was **107,053 prompt tokens**, zero cached, and **425 completion tokens**; HTTP 200, finish `stop`, server `truncated = 0`. Elapsed 448.03 s; prefill 251.65 tokens/s and decode 18.78 tokens/s per server timings. The server usage includes chat template; it is not an estimate from characters. This is one controlled simple arithmetic case, not evidence of general long-document reasoning reliability or near-full-context behavior.

## Resources, safety and artifacts

A background monitor sampled host-wide VRAM/GTT, RAM availability, global swap and memory PSI plus the model process VmSwap approximately every two seconds across startup and all four requests (248 samples). Peak VRAM **12.98 GiB**, peak GTT **0.421 GiB**, minimum host MemAvailable **23.62 GiB**, maximum global swap used **2.31 GiB**, maximum PSI some avg10 **2.72%**, and maximum model VmSwap **66.0 MiB** (final 62.4 MiB). Host global swap increased from about 1.67 to 2.31 GiB during monitoring, not necessarily attributable to the model. This monitor did not measure swap I/O rates; sampling and global totals cannot rule out transient thrashing or identify which pages were swapped. No resource guard fired: limits were 15.5 GiB VRAM, 10 GiB GTT, 6 GiB MemAvailable, PSI 20%, or 1150 s wall time. Total monitored run was about 498 s, under the 20-minute limit. Other host workloads were not continuously audited; moderate background activity was allowed.

After completion, model-specific unload returned `OK`; `/running` showed only the two pre-existing auxiliary models. No timeout or inference error occurred. Temporary script, fixture images, archive, JSON responses and sampled memory are under `/tmp/qwen-vr/` and are ephemeral. Archive SHA-256 `b4c32eb732c99eac24d16de24be78fd99309b5c00554554b3f7d9b6c33fbe9ec`. Table, chart, diagram image SHA-256 respectively `5195fa731ae37229e5c20a704a4c8393182cb033c0aad6f3a90f8f88878cbec9`, `ea9ee0232af90bb4b4fe4e76cf41ab9464476c54d2275f80c23ccce0decff0e0`, `8760aaf2835285c3497dd48c51d5ef8ff91f0d8c4928b277830e274080e1f973`. The working tree contained unrelated pre-existing changes, including staged deletions; they were not altered.
