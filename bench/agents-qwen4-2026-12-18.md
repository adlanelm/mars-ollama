# Pi and OpenCode on Qwen4 Q4 vs GSQ — 2026-12-18

Follow-up to `qwen4-ab-2026-12-18.md`: real agent sessions, not API calls. Pi 1.8.0 (`--thinking low`, user config in `~/.pi/agent`, SearXNG extension) and OpenCode 2.5.1 (`run --auto --standalone`, user `opencode.json`, SearXNG MCP). llama-swap v283-vulkan-b13326. One sample per cell, run sequentially with `bench/ab-monitor.py`.

Tasks (harness in `bench/agent-ab/`):
- **code**: small `inv` package with two bugs (`qty + price`, no whitespace/int/comment handling per docstrings) and an unimplemented `top_n`. Prompt: make the tests pass, follow docstrings, don't touch tests. Graded by the 3 visible tests and 8 hidden tests (whitespace, int qty, comments/blank lines, empty total, tie-break, n > len, n = 0).
- **search**: "Use the web search tool to find the year Python 3.0 was first released." Graded on answer 2008 and whether SearXNG was called.

| Client / model | code: visible | code: hidden | code tool calls | code wall | search answer | SearXNG used | search wall |
|---|---|---|---:|---:|---|---|---:|
| Pi / Q4 | 3/3 | 8/8 | 8 | ~84 s (incl. cold load) | 2008 | yes | ~11 s |
| Pi / GSQ | 3/3 | 8/8 | 9 | ~57 s (incl. cold load) | 2008 | yes | ~7 s |
| OpenCode / Q4 | 3/3 | 8/8 | 10 | ~107 s | 2008 | **no** (webfetch of docs.python.org) | ~180 s |
| OpenCode / GSQ | 3/3 | 8/8 | 11 | ~147 s | 2008 | yes (via code-mode `execute`) | ~72 s |

Walls come from driver/monitor timestamps (the driver's own timer failed: no `bc`; fixed in the saved copy). No run modified the tests.

## Findings

- Both models completed both tasks in both clients. On this task there is no quality difference between Q4 and GSQ.
- OpenCode 2.5.1 does not expose MCP tools directly: the model gets a code-mode `execute` tool and has to discover `tools.searxng.search` through it. GSQ did; Q4 used the built-in `webfetch` instead. One sample, so not a model difference, but SearXNG use in OpenCode is not reliable. `opencode mcp list` prints "No MCP servers configured" although `opencode debug config` shows `mcp.servers.searxng` and the tool works.
- OpenCode's prompt is large (~9–12k tokens per fresh request vs a few k for Pi), so every OpenCode step pays more prefill. Pi was faster than OpenCode on every cell.
- **Memory pressure on Q4 + OpenCode search**: during the 12k-token prefill, PSI full avg10 climbed to 23% and stayed above 10% for >30 s, with 26 GiB RAM available and VRAM at 1.3 GiB (Q4's `--lazy-mode on` + mmap with `-ngl 16`; the weights were paged back in from disk). Prefill ran at ~290 tok/s and one request took 2m12s. The monitor fired; the OpenCode process survived the monitor's process-group kill and finished the run itself (the result above is complete). GSQ peak PSI over its whole half was 3.5%. Single occurrence; the Q4 code run just before stayed at ~2%.
- Resources: peak VRAM 13.5 GiB, GTT 5.0 GiB, min available RAM 20.5 GiB on both halves.

## Limitations

One sample per cell, one small code task and one trivial search. This shows both clients work end to end with both models; it does not rank agent quality. No long sessions, compaction, or near-full context were tested.

## Reproduce

```
OUT=/some/dir setsid bench/agent-ab/driver.sh & bench/ab-monitor.py /some/dir/resources.jsonl $!
OUT=/some/dir python3 bench/agent-ab/grade.py
```
`MODELS="..."` overrides the model list. Pi needs `--approve` (in the driver) to run in an untrusted directory.
