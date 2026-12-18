#!/usr/bin/env python3
"""Read-only activity checks for cooperative GSQ trials; not GPU admission control."""
import json
import subprocess
import time
import urllib.request

AUX = {"bge-reranker-v2-m3", "snowflake-arctic-embed2"}
COMFY = (("comfyui", 8188), ("comfyui-trellis", 8189))


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=5)


def get_json(url):
    with urllib.request.urlopen(url, timeout=3) as response:
        return json.load(response)


def inflight_snapshot():
    deadline = time.monotonic() + 5
    with urllib.request.urlopen("http://127.0.0.1:11434/api/events", timeout=5) as response:
        for raw in response:
            if time.monotonic() > deadline:
                raise RuntimeError("timed out waiting for llama-swap inflight snapshot")
            if not raw.startswith(b"data:"):
                continue
            event = json.loads(raw[5:])
            if event.get("type") != "inflight":
                continue
            data = json.loads(event["data"])
            if data.get("operation") != "snapshot":
                raise RuntimeError("missing llama-swap inflight snapshot")
            requests = data.get("requests", [])
            if not isinstance(requests, list):
                raise RuntimeError("invalid llama-swap inflight requests")
            return requests
    raise RuntimeError("llama-swap event stream ended before inflight snapshot")


def check_llama():
    requests = inflight_snapshot()
    if requests:
        raise RuntimeError(f"llama-swap requests in flight: {requests!r}")
    running = get_json("http://127.0.0.1:11434/running")["running"]
    if not isinstance(running, list):
        raise RuntimeError("invalid llama-swap running response")
    for item in running:
        if item["model"] not in AUX or item["state"] != "ready":
            raise RuntimeError(f"unexpected llama-swap model: {item!r}")


def check_comfy():
    # ps -a distinguishes a stopped/missing service from an unreachable running one.
    raw = docker("ps", "-a", "--format", "{{json .}}")
    containers = {}
    for line in raw.splitlines():
        item = json.loads(line)
        containers[item["Names"]] = item["State"]
    for name, port in COMFY:
        state = containers.get(name)
        if state is None or state in ("exited", "created", "dead"):
            continue
        if state != "running":
            raise RuntimeError(f"{name} in uncertain state {state!r}")
        url = f"http://127.0.0.1:{port}"
        queue = get_json(url + "/queue")
        running, pending = queue["queue_running"], queue["queue_pending"]
        if not isinstance(running, list) or not isinstance(pending, list):
            raise RuntimeError(f"invalid {name} queue")
        arbiter = get_json(url + "/gpu-arbiter")
        admitting = arbiter["admitting"]
        waiting = arbiter["waiting"]
        if type(admitting) is not int or type(waiting) is not int:
            raise RuntimeError(f"invalid {name} arbiter")
        if running or pending or admitting != 0 or waiting != 0:
            raise RuntimeError(f"{name} queue or admission active")


def check_docling_paused():
    state = json.loads(docker("inspect", "docling-proxy"))[0]["State"]
    if not state["Running"] or not state["Paused"] or state["Restarting"]:
        raise RuntimeError("Docling is not paused and running")


def check_activity():
    check_llama()
    check_comfy()
    check_docling_paused()
