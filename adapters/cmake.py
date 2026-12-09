"""Generic CMake C++ adapter.

Used by the Milestone 2 fixtures (multi-translation-unit projects) and by any
CMake tree that is not an ns-3 checkout. It is still a *Control Plane* adapter:
the Go worker only ever sees ``BuildPlan`` / ``RunPlan`` payloads.
"""

from __future__ import annotations

import shlex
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
from adapters.metrics import apply_extract, parse_outputs

DEFAULT_EXCLUDES = [
    "build/**",
    "cmake-cache/**",
    "**/*.o",
    "**/CMakeFiles/**",
    ".cache/**",
]


class CMakeAdapter:
    name = "cmake"

    def fingerprint_rules(self) -> FingerprintSpec:
        return FingerprintSpec(include=["**/*"], exclude=list(DEFAULT_EXCLUDES))

    def plan_resources(self, params: dict[str, Any]) -> GangResourceSpec:
        gang_size = int(params.get("gang_size", 1) or 1)
        cores = int(params.get("cores", 1) or 1)
        if cores < 1:
            raise AdapterError("cores must be >= 1")
        return GangResourceSpec(
            gang_size=gang_size,
            cores_per_slot=cores,
            mem_mb_per_slot=max(256, int(params.get("mem_mb", 0) or 0)),
            required_fabric=params.get("fabric") or (None if gang_size == 1 else "rack-lan"),
            required_os=str(params.get("os", "linux")),
        )

    def make_build_plan(self, snapshot: SnapshotMeta, profile: str, jobs: int) -> BuildPlan:
        extra = ""
        jobs = max(1, jobs)
        script = (
            "set -eu\n"
            f"cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE={shlex.quote(profile)} {extra}\n"
            "cmake --build build -j {JOBS}\n"
        )
        return BuildPlan(
            strategy="on_worker_incremental",
            repo_id=snapshot.repo_id,
            tree_hash=snapshot.tree_hash,
            stream_key=snapshot.stream_key,
            build_profile=profile,
            compile_cmd=["/bin/sh", "-c", script],
            preserve_paths=["build"],
            build_cores=4,
            build_mem_mb=2048,
            artifact_globs=["build/**"],
        )

    def materialize_slot(self, params: dict[str, Any], seed: int, slot_ctx: SlotContext) -> RunPlan:
        target = str(params.get("target") or params.get("binary") or "").strip()
        if not target:
            raise AdapterError("cmake adapter requires `target` (executable name under build/)")
        if "/" in target:
            raise AdapterError("`target` must be a bare executable name, use `build_dir` to relocate")
        build_dir = str(params.get("build_dir", "build")).strip("/")
        run_args = [str(a) for a in params.get("run_args", [])]
        argv = [f"{{WORKSPACE}}/{build_dir}/{target}", *run_args]
        return RunPlan(
            argv=argv,
            cwd="{SLOT_DIR}",
            env={"NSAAS_TARGET": target},
            files_to_write={},
            collect_globs=["metrics.json", "results.json", "*.csv", "stdout.log", "stderr.log"],
            timeout_sec=int(params.get("timeout_sec", 3600) or 3600),
            nice_level=int(params.get("nice_level", 0) or 0),
        )

    def parse_metrics(
        self, slot_result_dir: Path, exit_code: int, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        metrics = parse_outputs(Path(slot_result_dir), exit_code)
        return apply_extract(Path(slot_result_dir), metrics, (params or {}).get("metrics_extract"))
