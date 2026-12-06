# Project guidance

This repository runs local AI services with Docker Compose. Inspect the current configuration and working-tree changes before editing; preserve unrelated work.

## Model and GPU safety

- Run one GPU workload at a time. Check active llama-swap requests and ComfyUI jobs before starting or switching models; monitor VRAM, GTT, available RAM, memory pressure and swap during large workloads. Stop on sustained pressure or model swapping. Idle auxiliary models may remain loaded.
- Download and pin model artifacts through `bin/llm-pull`; use `llama-swap/models.lock.yaml` as the manifest. Before removing a model, check shared assets and client references. See `docs/model-downloads.md` for the workflow.
- Read model cards for sampling settings. Treat configured context separately from filled-context and quality validation; record resource usage and limitations in `bench/`. For tuning and tests, follow `docs/local-model-testing.md`.
- Llama-swap configuration is not watched. Apply changes with `docker compose restart llama-swap` after checking for active requests. See `docs/gpu-switching.md` for GPU coordination and `docs/llama-swap-config.md` for routing.

## Navigation

- `docker-compose.yaml`: service definitions and resource limits.
- `llama-swap/config.yaml`: model commands and exclusive GPU routing.
- `pi/` (if present): Pi setup, settings deployment and extensions; check its current location before changing client configuration.
- `docs/models.md` and `bench/`: model rationale and measurements; older records can describe removed models or superseded settings. Verify current state against configuration and `bin/llm-pull du`.
- `docs/README.md`: index for Docling, ComfyUI, Colibri and other services.

## Changes and validation

- Keep commits to a single subject line, without a body or co-author trailers.
- Run targeted tests and configuration validation for each change. Report untested behavior and avoid claiming synthetic tests establish agent quality or long-context reliability.
