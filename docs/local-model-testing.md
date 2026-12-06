# Testing and tuning local models

This is the practical workflow for the RX 7800 XT (16 GiB VRAM), approximately 30 GiB host RAM, and llama-swap on port 11434. Current model commands and limits are in `llama-swap/config.yaml` and `docker-compose.yaml`; model files and revisions are pinned in `llama-swap/models.lock.yaml`. Historical records may refer to removed models or older builds.

## 1. Prepare and protect the desktop

1. Check what is active: `curl -s http://localhost:11434/running | jq`, `ss -tn state established '( sport = :11434 )'`, `docker compose ps`, and `free -h`. Check ComfyUI's queue if it is running. An idle client connection alone does not establish an active request; never interrupt an active job.
2. Use **one GPU workload at a time**. Idle reranker/embedding auxiliaries may stay loaded. Check free disk before downloading with `df -h ~/llm/models` and `bin/llm-pull du`. Pin and download only via `bin/llm-pull`; consult the model card for sampling. See [model-downloads.md](model-downloads.md).
3. Monitor available RAM, VRAM, GTT, PSI, system swap traffic and the model process's `VmSwap`. On this machine card1 was the Radeon during these measurements, but verify `/sys/class/drm/card*/device/` against the actual device before testing. Use `free -h`, `vmstat 1`, `cat /proc/pressure/memory`, and `bin/gpu-mode status`. Moderate background swap is acceptable; stop for sustained pressure, substantial model swap growth, or inadequate desktop headroom. Sampled `VmSwap` does not identify which pages are model weights; mmap file-backed paging is not anonymous swap.
4. Previous probes used a **15 GiB system-wide VRAM ceiling**, 10 GiB GTT ceiling and 8 GiB minimum available RAM. These are stop thresholds, not guarantees: polling may miss spikes and concurrent desktop work needs additional margin. Do not raise limits just to finish a test.

`bench/resource-watchdog.py` can wrap a command, but **kills its named Docker container** on pressure, monitoring failure, or any nonzero command exit. Its default container is the shared `llama-swap`, and it does not monitor dedicated VRAM or swap. Use it only when interruption is acceptable; prefer an isolated throwaway server and independently monitor missing metrics. `--test-no-stop` is for testing the watchdog, not a safety guarantee.

## 2. Establish the baseline

Record date, image/build, GPU/host, model revision and quant, projector/LoRA, context, slots, KV type, offload, cache, batch, sampling and reasoning settings. Record other resident workloads. Distinguish cold starts from warmed runs. `curl -s localhost:11434/v1/models | jq -r '.data[].id'` lists currently exposed models.

For a quick functional check of **one** vision/tool model:

```bash
BASE=http://localhost:11434 MODELS=qwen4-35b-a3b bash bench/smoke.sh
# Optional Docling checks cause additional GPU model swaps:
BASE=http://localhost:11434 MODELS=qwen4-35b-a3b DOCLING_SMOKE=1 bash bench/smoke.sh
```

The script prints results rather than asserting correctness; inspect the table transcription and tool name/arguments. Models execute sequentially, but any request may unload the current chat model. A short text smoke does not validate long context or vision.

For a broader synthetic check, inspect `bench/suite.py --help`. Example, using a fresh checkpoint:

```bash
SUITE_URL=http://localhost:11434 python3 bench/suite.py run /tmp/model-eval.jsonl qwen4-35b-a3b@low --samples 2 --max-tokens 16384
python3 bench/suite.py report /tmp/model-eval.jsonl --current qwen4-35b-a3b@low
```

The suite is resumable by model/task/sample, including rows that recorded errors: inspect error rows before resuming. The current working-tree version runs generated Python through bubblewrap and resource limits; the committed version may differ. Inspect `run_code` and verify the installed sandbox before use: Python isolation and a timeout alone are not a security sandbox. Use disposable synthetic inputs and do not run untrusted code on the host. A synthetic answer suite is not a Pi coding-agent benchmark. For practical checks, use disposable repositories and identical tasks, grading, budgets and number of attempts across models; inspect changes and independently run tests. Disposable directories alone do not sandbox Pi's tools.

## 3. Tune one variable at a time

Start with a short prompt and output while reserving the intended context. Compare repeated warm and cold results, then test the best candidate with actual long inputs. Measure prompt and generation tokens/s, wall time, correctness, MTP acceptance, VRAM/GTT, available RAM, model swap and system swap traffic. A loaded context is not a filled context: use the API's actual prompt-token count and check `finish_reason` and server truncation. Test a neutral needle plus tasks that combine multiple distant facts; separately check vision, tool calls, production concurrency and behavior after a model swap. Single synthetic needles do not prove general reasoning quality.

- **GPU/CPU split:** change `-ngl` or `--n-cpu-moe` separately; lower GPU offload can free VRAM for KV but may slow generation. Inkling's looped architecture uses a manual expert split and `--no-op-offload`; see [Inkling 128k results](../bench/inkling-pi-128k-deployment.md).
- **Batch and context:** compare `-b`/`-ub` with identical prompt lengths and context. Larger batches can improve prefill but consume more VRAM. Account for output, image and tool tokens as well as input.
- **MoE cache:** `--moe-cache-mib` is a *GPU* cache for eligible CPU-resident experts, not free memory or a host RAM cache. Check the server logs to confirm it activates. Qwen4's tested split disabled it; forcing eligibility was slower in the short test. See [Qwen4 optimization](../bench/qwen4-optimization.md) and [earlier cache sweep](../bench/moe-cache-2026-10-22.md).
- **Qwen4:** its n-gram table is in the second shard; current settings use lazy mmap with `per_layer_token_embd=CPU`. Keep that override when testing. The measured production candidate is 16 GPU layers, 128k, one slot and MTP depth 2. `--no-kv-offload` places KV on host RAM and can make longer context fit, but the measured 256k CPU-KV decode was much slower. [Filled-context results](../bench/context-max-2026-12-05.md) distinguish 128k, 192k and 256k experiments and their limitations.

For a guarded **throwaway** filled-context Qwen4 probe, inspect the script before running; it contains machine-specific model paths, DRM card indices, image tag, port 18099 and container name:

```bash
mkdir -p bench/qwen4-sweep-logs
python3 bench/qwen4-filled-sweep.py qwen4 131072 16 > /tmp/qwen4-128k-probe.log 2>&1
```

The script fills a synthetic repeated archive, checks resource and production activity while running, and removes `context-max-probe` in `finally`. Its resource monitoring is reactive, and an external kill can bypass cleanup; check `docker ps -a --filter name=context-max-probe` afterward. The script prints the response and peaks: verify the marker, token count and stop status yourself. `bench/context-max-probe.py` is a related three-model probe; inspect its flags and swap thresholds before use. Experimental scripts describe their own limitations; don't assume their flags match production.

## 4. Apply and verify

Choose the fastest setting that meets the required correctness, context and desktop headroom—not the highest offload that happens to start. Edit the appropriate entry in `llama-swap/config.yaml` without changing unrelated model defaults. Validate with:

```bash
docker compose config -q
docker exec llama-swap /app/llama-swap -config /config/config.yaml -validate
```

After checking active requests, apply with `docker compose restart llama-swap`; it does not watch config. Verify `/health`, `/v1/models`, logs, a short request and any affected vision/tool behavior. Record results, errors, incomplete runs and actual token counts in `bench/`, together with the exact settings and reproducible commands. Update Pi model context metadata separately when applicable; server context and client output budgeting are distinct. A changed configuration is not validated merely because it loads.
