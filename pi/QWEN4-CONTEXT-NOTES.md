# Qwen4 long-input Pi budgeting

## Default llama-swap path (2026-12-06; CPU mock validated)

`extensions/qwen-default.ts` registers a `mars` streaming override for Qwen4 at
`http://mars.internal:11434/v1` only. It delegates serialization and streaming to
Pi's OpenAI implementation but bypasses `streamSimple`'s input estimate, retaining
the caller/model output cap (at most 32768). A final transport guard rejects unsafe
payload rewrites such as `n_predict` and enforces the cap. Other models and other
endpoints retain Pi's existing behavior. Pi loads the extension automatically from
its agent extensions directory (as installed by `bin/pi-setup`).

Safety is enforced **by the actual inference server**, not by a client estimate or
separate token-count request: Qwen4's configured b12973 llama-server now explicitly
uses `--no-context-shift`. Its source rejects an input that fills/exceeds the slot,
and stops generation at the actual remaining context capacity with a length stop.
It tokenizes the actual rendered chat (including tools and images). The requested
max output may exceed the remaining room: the server stops at capacity rather than
shifting away earlier context. This is intentionally not an exact preflight or a
promise of a complete answer. A near-full prompt can still produce only a very short
answer, and Pi's own auto-compaction can run before the provider is called.

**Deployment invariant:** the Qwen4 model behind `mars.internal:11434` must remain
llama.cpp b12973 (or a version verified to have these same guarantees), with
`--no-context-shift`, and llama-swap must route that model to that server. Do not
use this bypass against a different backend, a changed model mapping, or a server
with context shifting enabled. `PI_QWEN4_SWAP_URL` overrides the matching endpoint
only for an equivalent deployment under operator control and carries the same
invariant. Model or server configuration changes require rechecking it. Apply the
config via the normal llama-swap restart **before relying on the fix**; no restart
or GPU use was done here. With the configured `--mmproj`, b12973 also disables
context shifting automatically, but the explicit flag makes the invariant clear.

CPU tests use an SSE mock, including a 604522-character attachment and non-Qwen
passthrough; they do not prove live llama-swap routing, multimodal inference, or
real server truncation. Source checked: llama.cpp b12973
`tools/server/server-context.cpp`, input rejection in prompt processing and
`process_token` limit when `!params_base.ctx_shift`. Run a real short/long/oversize
smoke test when GPU use is safe, and verify server logs/finish reasons. Existing
conversations may need `/reload` or a Pi restart to load the extension.

## Background: Pi estimate and preflight constraints

Pi 1.8.0's `pi-ai/dist/utils/estimate.js` estimates text at one token per 3.5 JavaScript UTF-16 code units. `dist/api/simple-options.js` uses that estimate to clamp requested output, to a minimum of one token. The measured 604,522-byte attachment described in `bench/context-max-2026-12-05.md` caused this clamp even though the server reported 107,536 prompt tokens in a 131,072-token context. This is not a measurement of general long-context quality.

The `before_provider_request` extension hook sees the serialized request, but **is not a fail-closed safety gate**: in Pi 1.8.0 `core/extensions/runner.js` catches handler errors and continues with the last payload. Returning a fixed `max_completion_tokens`, raising the advertised context window, or throwing on preflight failure there would therefore not provide a safe general fix. Later extensions can also rewrite the payload. The `mars` provider currently uses `openai-completions`, and Qwen4 is now registered in `pi/models.json` and selected as the Pi default; the normal default path now uses the server-enforced limit described above.

A safe implementation needs a fail-closed transport/provider boundary around the *final* request, with the exact server model, context size, chat template, tools and generation options accounted for. It must reject when accounting is unavailable or the remaining room is nonpositive, and never raise the requested budget beyond actual room or the caller/model cap. Images require their actual multimodal token cost or explicit rejection. A server-side preflight must also handle model swaps/configuration changes between counting and inference; otherwise it is not a guarantee. A conservative byte bound alone is unlikely to solve the observed attachment because its size already exceeds the entire window.

The earlier investigation did not perform GPU validation. The normal default path avoids the one-token estimate clamp but still relies on the server invariant above. Tests should include the observed long attachment shape, adversarial token-dense UTF-8, tool schemas/history, empty room, tokenizer/preflight failures, cancellation, model changes, images, and non-Qwen passthrough before any separate GPU validation.

## Opt-in implementation (2026-12-06; live inference not yet validated)

`extensions/qwen-exact.ts` registers `mars-qwen-exact/qwen4-35b-a3b` separately from
`mars`, delegates Pi's normal OpenAI serialization/stream handling to its full stream
(not `streamSimple`), and wraps its final fetch in `qwen-budget.mjs`. After all payload
hooks, the wrapper sends the same chat payload to llama.cpp b12973's
`/v1/chat/completions/input_tokens`, then sends it to `/v1/chat/completions` with the
output capped to the least of caller cap, 32768, and 131072 minus the exact count minus
one reserved token. It rejects missing/invalid counts, empty room, native `n_predict`
(which llama.cpp gives precedence over `max_tokens`), multiple completions, other model
IDs and non-text content. It does not change `mars` or advertise a fake context size.
The count endpoint in b12973 uses the same OpenAI chat parser/template and text or
multimodal tokenizer as inference. Images are deliberately not supported here.

**Required deployment invariant:** point `PI_QWEN4_DIRECT_URL` (default
`http://127.0.0.1:19090/v1`) directly to a dedicated, single-model llama-server
process with the Qwen4 GGUF and template pinned, `-c 131072 -np 1 --jinja
--no-context-shift`; do not point at llama-swap, a router, a load balancer, or a server
that may be replaced/reconfigured between count and inference. Client-side checks cannot
prove that invariant or atomically bind the two HTTP requests. Restrict access so the
endpoint cannot be changed by an untrusted party, and do not run it alongside competing
GPU workloads. If the deployed context differs, this budget is not safe. This setup is
opt-in and is not included in compose or started automatically. Pi auto-compaction can
still use its own estimate before this provider is called.

CPU-only validation: `node --test pi/tests/*.test.mjs` exercises mismatch, tool schemas,
limits, error cases and real Pi 1.8.0 OpenAI SSE against a mock. `pi -e
"$PWD/pi/extensions/qwen-exact.ts" --list-models mars-qwen-exact` confirms registration.
For a real integration test, the GPU owner should start the dedicated b12973 server
with the same model/flags as `llama-swap/config.yaml` but its own fixed port and the
invariant above; then run:

```sh
export PI_QWEN4_DIRECT_URL=http://127.0.0.1:19090/v1
pi -e "$PWD/pi/extensions/qwen-exact.ts" --provider mars-qwen-exact \
  --model qwen4-35b-a3b --no-session -p 'Reply with OK.'
# Repeat with the measured long attachment, e.g.:
pi -e "$PWD/pi/extensions/qwen-exact.ts" --provider mars-qwen-exact \
  --model qwen4-35b-a3b --no-session -p @/path/to/attachment.txt 'Summarize this.'
```

Compare server count, actual inference prompt usage, output cap and streaming for both
short and long cases, including tools/history; confirm oversized input is rejected with
no inference request. This has not been run on the real server: no conclusion about
live compatibility, Qwen4 maximum usable context, reliability, or quality follows from
the mock tests. A server restart/model replacement during a request remains a TOCTOU
risk; enforce the invariant operationally or move this check inside llama-server.
