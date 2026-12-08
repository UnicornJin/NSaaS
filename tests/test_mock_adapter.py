"""``mock`` adapter: declared plans must actually run and produce metrics."""

from __future__ import annotations

import subprocess
from pathlib import Path

from adapters.mock import MockAdapter
from control_plane.models import SlotContext


def _ctx() -> SlotContext:
    return SlotContext(slot_id="slot_1", rank=0, gang_size=1, node_id="node_a", fabric_ip="127.0.0.1")


def _run(tmp_path: Path, params: dict, seed: int = 7) -> tuple[int, str, str]:
    adapter = MockAdapter()
    plan = adapter.materialize_slot(params, seed, _ctx())
    for name, content in plan.files_to_write.items():
        (tmp_path / name).write_text(content, encoding="utf-8")
    proc = subprocess.run(plan.argv, cwd=tmp_path, capture_output=True, text=True, timeout=60)
    return proc.returncode, proc.stdout, proc.stderr


def test_materialize_contract() -> None:
    plan = MockAdapter().materialize_slot(
        {"tag": "t", "sleep_sec": 1, "fail": False, "mem_mb": 0}, 3, _ctx()
    )
    assert plan.argv[0] == "/bin/sh"
    assert plan.cwd == "{SLOT_DIR}"
    assert "metrics.json" in plan.collect_globs
    assert plan.timeout_sec and plan.timeout_sec >= 120


def test_runs_and_writes_metrics(tmp_path: Path) -> None:
    code, out, _ = _run(tmp_path, {"tag": "alpha", "sleep_sec": 1, "fail": False, "mem_mb": 0})
    assert code == 0, out
    assert "[mock] start tag=alpha" in out
    metrics = MockAdapter().parse_metrics(tmp_path, 0)
    assert metrics["tag"] == "alpha"
    assert metrics["seed"] == 7
    assert metrics["ok"] is True
    assert 0.5 <= metrics["duration_sec"] <= 30


def test_failure_propagates(tmp_path: Path) -> None:
    code, _, err = _run(tmp_path, {"tag": "bad", "sleep_sec": 0, "fail": True, "mem_mb": 0})
    assert code == 3
    assert "deliberate failure" in err
    assert MockAdapter().parse_metrics(tmp_path, 3)["ok"] is False


def test_memory_allocation_and_gang_fields(tmp_path: Path) -> None:
    code, out, _ = _run(tmp_path, {"tag": "mem", "sleep_sec": 0, "fail": False, "mem_mb": 8})
    assert code == 0, out
    metrics = MockAdapter().parse_metrics(tmp_path, 0)
    assert metrics["mem_mb"] == 8
    assert (tmp_path / "mock_params.json").is_file()
