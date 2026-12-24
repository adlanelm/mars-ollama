# mars-ollama docs

This repo runs the local AI stack: **llama-swap + llama.cpp** on `:11434`, docling-proxy, and optional GPU services. Some linked documents describe historical migration decisions; consult the live configuration for current settings. Client configuration is managed separately; the repository contains the shared SearXNG helper and Pi search extension. Measurements: [../bench/llama-swap-results.md](../bench/llama-swap-results.md).

| Doc | What's in it |
|---|---|
| [architecture.md](architecture.md) | Current vs target stack, request flow, groups and swapping, VRAM/RAM budgets, ports, design decisions |
| [models.md](models.md) | Audit of the old Ollama models (MoE fact-check), target quants and parameters with sizing math, sampling, which model to use for what |
| [local-model-testing.md](local-model-testing.md) | Current practical workflow for safe model tests, context probes and tuning |
| [model-downloads.md](model-downloads.md) | `llm-pull` (replaces `ollama pull`): manifest, pinning, verification, Ollama import with charsmap fixup; `-hf` quick experiments |
| [llama-swap-config.md](llama-swap-config.md) | The live `config.yaml` and compose service explained: flags, groups, pinned image, mounts |
| [clients.md](clients.md) | Reconfiguring Open WebUI (chat, RAG embeddings, reranker), docling and Page Assist; alias table |
| [colibri.md](colibri.md) | Slow big-model tier: use cases, integration, disk and RAM gates |
| [gpu-switching.md](gpu-switching.md) | Sharing one 16 GB GPU between LLMs, ComfyUI, docling and editors: automatic llama-swap/ComfyUI arbitration ([gpu-guard + gpu_arbiter](gpu-switching.md#automatic-arbitration-llama-swap---comfyui)), `gpu-mode` override |
| [gamekit](../../gamekit/README.md) (separate repo `~/devel/gamekit`) | Game development: workflow, `game-init`, local agent, asset pipeline ([game-asset-workflow.md](../../gamekit/docs/game-asset-workflow.md)). The services below are what it uses |
| [trellis.md](trellis.md) | TRELLIS.2 image → textured .glb on ROCm (gfx1101): build, pins, how to run, measurements, licences |
| [acestep.md](acestep.md) | ACE-Step 1.5 text-to-music on ROCm (gfx1101): container recipe, tier settings, timings, VRAM, licences |
| [skintokens.md](skintokens.md) | SkinTokens/TokenRig auto-rigging feasibility test on gfx1101 (PR #14): recipe, timings, VRAM, rig quality, licences |
| [kokoro.md](kokoro.md) | Kokoro TTS on CPU (`:8880`, OpenAI-compatible `/v1/audio/speech`) for Open Notebook podcasts: image pin, limits, idle unload, voices, measured speed |
| [krita.md](krita.md) | Krita 6 (pacman) + krita-ai-diffusion v2.0.1 as a custom-server client of the local ComfyUI: install, connect, styles, limits, troubleshooting |
| [library-md.md](library-md.md) | `bin/library-md`: Calibre library to a categorised Markdown copy for local RAG: output format, conversion routes (pandoc, docling OCR), LLM classification with outdated marking, GPU rule, resumability, timings |
| [licenses.md](licenses.md) | Licence registry for everything that can put content into the game (verdicts, conditions, revisions), already-produced assets, prioritised replacement plan, provenance tagging |

## Current models (2026-12-21)

The live list is `llama-swap/config.yaml`; files are pinned in `llama-swap/models.lock.yaml`. Chat models share one GPU slot (requesting one unloads the other); the aux models stay loaded.

| ID | Model | Role |
|---|---|---|
| `qwen4-35b-a3b` (`qwen4`) | ISTA-DASLab Qwen4-35B-A3B GSQ-RCO Q3_K + Q8_0 n-gram, 384k, vision | Default chat/agent model in Pi and OpenCode; the only Qwen4 route |
| `glimmer-1.5-30b` | unsloth Muse Glimmer 1.5 30B UD-IQ3_M, 128k, vision | Second chat model: hard reasoning at `xhigh` ([vs Qwen4](../bench/glimmer-1.5-vs-qwen4-2026-12-21.md), [vs ISTA IQ3_S](../bench/glimmer-ista-vs-unsloth-2026-12-23.md)); switching to/from Qwen4 costs 2-3 min of memory pressure |
| `inkling-2-mini-pi` | bartowski Inkling 2 Mini IQ4_XS + Pi LoRA, 128k, vision | Experimental; OpenCode's small model |
| `granite-vision-4.1`, `granite-docling` | Granite Vision 4.1 4B, Granite Docling 258M | Docling picture description and conversion |
| `colibri-big` (`qwen3.8-flash-next`) | Qwen3.8-Flash-Next FP8 through colibri, read from NVMe | Slow batch/overnight tier ([colibri.md](colibri.md)) |
| `snowflake-arctic-embed2` (+ `-gpu`), `bge-reranker-v2-m3` | Embeddings and reranker | Aux, always loaded |

Removed on 2026-12-18: `qwen3.8-27b-gsq`. Removed on 2026-12-21: the unsloth UD-Q4_K_XL Qwen4 build, `qwen4-35b-a3b-gsq-384k` (GSQ IQ3_XXS) and the GSQ Q4_K_S test build; `qwen4` now serves GSQ Q3_K. Added on 2026-12-24: `glimmer-1.5-30b` (ISTA GSQ-RCO IQ3_S was tested and not kept: same hard-set score, twice the KLD).

### Qwen4: why GSQ Q3_K (decided 2026-12-21)

One Qwen4 route, so the GPU never swaps between Qwen4 variants. Q3_K was compared with the unsloth UD-Q4_K_XL build ("stock") and the GSQ IQ3_XXS and Q4_K_S builds, all on llama-swap v283-vulkan-b13326:

| | Stock Q4 | GSQ IQ3_XXS | **GSQ Q3_K** | GSQ Q4_K_S |
|---|---:|---:|---:|---:|
| Suite, 30 tasks x 2 samples, `@low` | 97% | 95% | **98%** | 97% |
| Code (16 samples) | 100% | 95% | 93% | 87% |
| Decode tok/s, short tasks | 29.4 | 36.3 | **45.5** | 46.8 |
| Filled 370k prompt: 3-fact recall / prefill / decode | 3/3 / 179 / 3.6 (`-ngl 8`) | 315k: 3/3 / 337 / 26 | **3/3 / 324 / 39** | not tested |
| Model file | 37 GB | 15.5 GB | 16.6 GB | 20.9 GB |

All passed multi-turn tools, vision, a tool call and short Pi and OpenCode code-fix and search runs. Q3_K runs at 384k with peak VRAM 12.7 GiB, memory pressure under 1% and little swap; stock Q4 needs half its GPU layers to reach 384k and then grew swap by ~2.9 GiB. On code the stock build lost no samples and Q3_K lost three (two on `c-glob`); with 2 samples per task that is not a measured difference, and the model card's larger benchmarks put both at base-model level. If real coding work shows a gap, the stock build is the fallback (re-download with `bin/llm-pull`).

Records: [qwen4-ab-2026-12-18.md](../bench/qwen4-ab-2026-12-18.md), [qwen4-gsq-k-builds-2026-12-18.md](../bench/qwen4-gsq-k-builds-2026-12-18.md), [qwen4-gsq-q3k-384k-2026-12-19.md](../bench/qwen4-gsq-q3k-384k-2026-12-19.md), [qwen4-stock-384k-2026-12-19.md](../bench/qwen4-stock-384k-2026-12-19.md), [agents-qwen4-2026-12-18.md](../bench/agents-qwen4-2026-12-18.md). Still untested: long agent sessions, reasoning over real long documents, and vision at long context.

## How do I…

| Task | After migration |
|---|---|
| See available models | `curl -s localhost:11434/v1/models \| jq '.data[].id'` |
| See what's loaded | `curl -s localhost:11434/running` |
| Download a new model (the `ollama pull` replacement) | `bin/llm-pull add <org>/<repo>-GGUF <QUANT>`, paste the printed snippet into `llama-swap/config.yaml`, then `docker compose restart llama-swap` ([model-downloads.md](model-downloads.md)) |
| Try a model quickly | Add a config entry with `llama-server -hf <repo>:<quant>` ([model-downloads.md](model-downloads.md#tier-2)) |
| Check for updated GGUFs | `bin/llm-pull outdated` |
| Switch chat models | Just request the other model id. llama-swap unloads the current one |
| Free the GPU for ComfyUI | Automatic: a ComfyUI prompt unloads the LLM first, and a chat request frees ComfyUI first ([gpu-switching.md](gpu-switching.md#automatic-arbitration-llama-swap---comfyui)). Manual: `bin/gpu-mode comfy` / `bin/gpu-mode llm` |
| Roll back to Ollama | Not possible any more: Ollama and its data were removed 2026-10-13 (ROADMAP Phase 5) |

## Keeping things up to date
Run `bin/check-updates`: one table of pinned vs latest for models, git pins (ComfyUI and its custom nodes, trellis, colibri), the llama-swap image, torch in `comfyui-rocm` and the Krita plugin and the Blender and Unity MCP pins (in ~/devel/gamekit). It only reports (exit 4 if anything is OUTDATED, 2 on network failure).
- To update a pin: edit it in the file named in the table's first column, rebuild the image, then run `trellis/licence-check.py` and the smoke test `trellis/run_workflow.py --image concept.png`.
- Models: `bin/llm-pull update <id>` for GGUFs; edit `comfyui/models.txt` for ComfyUI files, then `bin/comfy-pull`.
- A ComfyUI update builds a new `comfyui-rocm:<ver>` tag and rebuilds and recreates only `comfyui`; the old tag is kept while TRELLIS uses it (`trellis/Dockerfile` `COMFY_BASE`). TRELLIS moves to a new base only when you choose to: bump `COMFY_BASE`, rebuild, licence-check, smoke test. Remove an old base tag only after nothing uses it.
- Pins stay where they are; nothing is bumped automatically.
- After a torch/ROCm update, re-run the idle-CPU check in [rocm-idle-spin.md](rocm-idle-spin.md) (known ROCm 7.x runtime spin, one core at 100% while ComfyUI is up).

## Conventions
- **[verify]** marks a claim that could not be confirmed from a primary source during research (2026-10-10/11). Resolve it in the roadmap phase where it appears.
- Paths: models live in `~/llm/models` (mounted read-only), config in `./llama-swap/`, helper scripts in `./bin/`.
