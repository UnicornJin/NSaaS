"""``mock`` simulator adapter.

Produces a self-contained POSIX shell + Python payload that:

* optionally allocates ``mem_mb`` for ``sleep_sec`` seconds,
* writes ``metrics.json`` (parsed back into ``task_groups.metrics_json``),
* exits non-zero when ``fail: true`` so failure propagation can be tested.

No source snapshot or compilation is involved, which is exactly what the
Milestone 1 end-to-end proof needs.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from control_plane.models import (
    BuildPlan,
    FingerprintSpec,
    GangResourceSpec,
    RunPlan,
    SlotContext,
    SnapshotMeta,
)

from adapters.base import AdapterError

_PAYLOAD = r'''
import json, os, sys, time

params = __PARAMS__
started = time.time()
print(f"[mock] start tag={params['tag']} sleep={params['sleep_sec']}s rank={params['rank']} gang={params['gang_size']}", flush=True)
if params["fail"]:
    print(f"[mock] deliberate failure tag={params['tag']}", file=sys.stderr, flush=True)

hold = None
if params["mem_mb"] > 0:
    hold = bytearray(int(params["mem_mb"]) * 1024 * 1024)
    hold[0] = 1

sleep_sec = float(params["sleep_sec"])
interval = float(params.get("log_every_sec") or 0)
if interval > 0:
    ticks = int(sleep_sec / interval)
    for i in range(ticks):
        time.sleep(interval)
        print(f"[mock] tick {i + 1}", flush=True)
    time.sleep(max(0.0, sleep_sec - ticks * interval))
else:
    time.sleep(sleep_sec)

metrics = {
    "tag": params["tag"],
    "sleep_sec": params["sleep_sec"],
    "rank": params["rank"],
    "gang_size": params["gang_size"],
    "node_id": params["node_id"],
    "seed": params["seed"],
    "mem_mb": params["mem_mb"],
    "duration_sec": round(time.time() - started, 3),
}
with open("metrics.json", "w", encoding="utf-8") as fh:
    json.dump(metrics, fh, indent=2, sort_keys=True)
print(f"[mock] wrote metrics.json duration={metrics['duration_sec']}s", flush=True)
if hold is not None:
    del hold
if params["fail"]:
    sys.exit(3)
sys.exit(0)
'''

_METRIC_FIELDS = ("tag", "sleep_sec", "rank", "gang_size", "node_id", "seed", "mem_mb", "duration_sec")


class MockAdapter:
    name = "mock"

    def fingerprint_rules(self) -> FingerprintSpec:
        return FingerprintSpec(include=["**/*"], exclude=["build/**", ".git/**"])

    def plan_resources(self, params: dict[str, Any]) -> GangResourceSpec:
        gang_size = int(params.get("gang_size", 1) or 1)
        if gang_size < 1:
            raise AdapterError("gang_size must be >= 1")
        cores = int(params.get("cores", 1) or 1)
        if cores < 1:
            raise AdapterError("cores must be >= 1")
        mem_mb = int(params.get("mem_mb", 0) or 0)
        fabric = params.get("fabric")
        if gang_size > 1 and not fabric:
            fabric = "rack-lan"
        return GangResourceSpec(
            gang_size=gang_size,
            cores_per_slot=cores,
            # The scheduler applies the 1.15 memory headroom factor on top.
            mem_mb_per_slot=max(256, mem_mb),
            required_fabric=fabric if gang_size > 1 else None,
            required_os=str(params.get("os", "linux")),
        )

    def make_build_plan(self, snapshot: SnapshotMeta, profile: str, jobs: int) -> BuildPlan:
        # No build step: an empty compile_cmd tells the worker to skip BUILDING.
        return BuildPlan(
            strategy="on_worker_incremental",
            repo_id=snapshot.repo_id,
            tree_hash=snapshot.tree_hash,
            stream_key=snapshot.stream_key,
            build_profile=profile,
            compile_cmd=[],
            preserve_paths=[],
            artifact_globs=[],
        )

    def materialize_slot(self, params: dict[str, Any], seed: int, slot_ctx: SlotContext) -> RunPlan:
        clean = self._normalize(params)
        payload = {
            **clean,
            "rank": slot_ctx.rank,
            "gang_size": slot_ctx.gang_size,
            "node_id": slot_ctx.node_id,
            "seed": seed,
        }
        script = _PAYLOAD.replace("__PARAMS__", repr(payload))
        return RunPlan(
            argv=["/bin/sh", "-c", "python3 - <<'NSaaS_MOCK'\n" + script + "\nNSaaS_MOCK"],
            cwd="{SLOT_DIR}",
            env={"NSAAS_MOCK_TAG": clean["tag"]},
            files_to_write={"mock_params.json": json.dumps(payload, indent=2, sort_keys=True)},
            collect_globs=["metrics.json", "mock_params.json", "stdout.log", "stderr.log"],
            timeout_sec=int(clean["sleep_sec"]) + 120,
            nice_level=0,
        )

    def parse_metrics(
        self, slot_result_dir: Path, exit_code: int, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        metrics: dict[str, Any] = {"exit_code": exit_code}
        candidate = Path(slot_result_dir) / "metrics.json"
        if candidate.is_file():
            try:
                raw = json.loads(candidate.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                raw = {}
            if isinstance(raw, dict):
                metrics.update({k: raw[k] for k in _METRIC_FIELDS if k in raw})
        metrics["ok"] = exit_code == 0
        return metrics

    @staticmethod
    def _normalize(params: dict[str, Any]) -> dict[str, Any]:
        sleep_sec = float(params.get("sleep_sec", 1))
        if not 0 <= sleep_sec <= 24 * 3600:
            raise AdapterError("sleep_sec must be within [0, 86400]")
        mem_mb = int(params.get("mem_mb", 0) or 0)
        if mem_mb < 0:
            raise AdapterError("mem_mb must be >= 0")
        log_every_sec = float(params.get("log_every_sec", 0) or 0)
        if log_every_sec < 0:
            raise AdapterError("log_every_sec must be >= 0")
        tag = str(params.get("tag", "mock"))[:64]
        return {
            "log_every_sec": log_every_sec,
            "sleep_sec": sleep_sec,
            "fail": bool(params.get("fail", False)),
            "mem_mb": mem_mb,
            "tag": tag,
        }
