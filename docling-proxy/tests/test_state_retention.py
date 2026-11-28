import json
import os
import time
from datetime import datetime, timedelta, timezone

import pytest

from docling_proxy.state import TaskStateStore


def make_task(store: TaskStateStore, task_id: str, status: str, age_sec: float) -> None:
    task_dir = store.tasks_dir / task_id
    for sub in ("parts", "inputs", "source", "result"):
        (task_dir / sub).mkdir(parents=True)
        (task_dir / sub / "x").write_text("data")
    updated = datetime.now(timezone.utc) - timedelta(seconds=age_sec)
    (task_dir / "manifest.json").write_text(json.dumps({"task_id": task_id, "status": status, "updated_at": updated.isoformat()}))


@pytest.mark.asyncio
async def test_prune_intermediates_keeps_manifest_and_result(tmp_path):
    store = TaskStateStore(tmp_path)
    make_task(store, "t1", "success", 0)

    await store.prune_intermediates("t1")

    task_dir = store.tasks_dir / "t1"
    assert sorted(p.name for p in task_dir.iterdir()) == ["manifest.json", "result"]
    assert (task_dir / "result" / "x").exists()


@pytest.mark.asyncio
async def test_reap_finished_removes_only_old_terminal_tasks(tmp_path):
    store = TaskStateStore(tmp_path)
    make_task(store, "old-success", "success", 7200)
    make_task(store, "old-failure", "failure", 7200)
    make_task(store, "old-started", "started", 7200)
    make_task(store, "old-pending", "pending", 7200)
    make_task(store, "new-success", "success", 10)
    incoming = tmp_path / ".incoming"
    incoming.mkdir()
    (incoming / "stale").write_text("x")
    (incoming / "fresh").write_text("x")
    old = time.time() - 7200
    os.utime(incoming / "stale", (old, old))

    reaped = await store.reap_finished(3600)

    assert sorted(reaped) == ["old-failure", "old-success"]
    assert sorted(p.name for p in store.tasks_dir.iterdir()) == ["new-success", "old-pending", "old-started"]
    assert sorted(p.name for p in incoming.iterdir()) == ["fresh"]


@pytest.mark.asyncio
async def test_reap_finished_disabled_with_zero_retention(tmp_path):
    store = TaskStateStore(tmp_path)
    make_task(store, "old-success", "success", 10**7)

    assert await store.reap_finished(0) == []
    assert (store.tasks_dir / "old-success").exists()
