"""``ns-3`` adapter (``on_worker_incremental``).

Default flow on a real ns-3 checkout::

    ./ns3 configure --build-profile=optimized --enable-examples   # only if build/ is absent
    ./ns3 build -j N <target>

``preserve_paths = ["build", "cmake-cache"]`` keeps the CMake/Ninja state on the
worker so subsequent submissions compile only what changed.

A ``builder: cmake`` escape hatch is available for ns-3-style CMake trees whose
``./ns3`` wrapper is absent (e.g. trimmed fixtures); it issues the same
configure/build pair directly.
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
from adapters.placeholders import render_argv

DEFAULT_EXCLUDES = [
    "build/**",
    "cmake-cache/**",
    "**/*.o",
    "**/*.a",
    "**/CMakeFiles/**",
    ".cache/**",
    "testpy-output/**",
    "**/*.pcap",
    "**/*.xml",
]

DEFAULT_CONFIGURE = ["--build-profile=optimized", "--enable-examples", "--disable-tests"]


def _q(values: list[Any]) -> str:
    return " ".join(shlex.quote(str(v)) for v in values)


class NS3Adapter:
    name = "ns3"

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
            mem_mb_per_slot=max(256, int(params.get("mem_mb", 1024) or 1024)),
            required_fabric=params.get("fabric") or (None if gang_size == 1 else "rack-lan"),
            required_os=str(params.get("os", "linux")),
        )

    def make_build_plan(self, snapshot: SnapshotMeta, profile: str, jobs: int) -> BuildPlan:
        builder = str(profile or "ns3")
        # ``profile`` doubles as the builder selector when it is "cmake",
        # otherwise the ns-3 native wrapper is used.
        builder_mode = "cmake" if builder == "cmake" else "ns3"
        jobs = max(1, jobs)
        if builder_mode == "cmake":
            script = (
                "set -eu\n"
                "cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release\n"
                "cmake --build build -j {JOBS}\n"
            )
        else:
            configure = _q(DEFAULT_CONFIGURE)
            script = (
                "set -eu\n"
                "if [ ! -d ./ns3 ]; then echo 'ns-3 wrapper missing' >&2; exit 2; fi\n"
                "if [ ! -d build ]; then\n"
                f"  if [ -x ./ns3 ]; then ./ns3 configure {configure}; else python3 ./ns3 configure {configure}; fi\n"
                "fi\n"
                "if [ -x ./ns3 ]; then ./ns3 build -j {JOBS}; else python3 ./ns3 build -j {JOBS}; fi\n"
            )
        return BuildPlan(
            strategy="on_worker_incremental",
            repo_id=snapshot.repo_id,
            tree_hash=snapshot.tree_hash,
            stream_key=snapshot.stream_key,
            build_profile=profile,
            compile_cmd=["/bin/sh", "-c", script],
            preserve_paths=["build", "cmake-cache"],
            build_cores=8,
            build_mem_mb=4096,
            artifact_globs=["build/**"],
        )

    def materialize_slot(self, params: dict[str, Any], seed: int, slot_ctx: SlotContext) -> RunPlan:
        subdir = str(params.get("subdir") or "").strip("/")
        run_cmd = params.get("run_cmd")

        target = str(params.get("target") or "").strip()
        binary = str(params.get("binary") or (f"build/{target}" if target else "")).strip()
        if not binary and not run_cmd:
            raise AdapterError("ns3 adapter requires `target` (e.g. scratch/my-sim), `binary` or `run.cmd`")
        if binary and (binary.startswith("/") or ".." in binary.split("/")):
            raise AdapterError("`binary` must be a relative path inside the workspace")

        run_args = [str(a) for a in params.get("run_args", [])]
        if params.get("param_flags", True):
            for key, value in (params.get("attributes") or {}).items():
                if isinstance(value, bool):
                    value = "true" if value else "false"
                run_args.append(f"--{key}={value}")
        if params.get("seed_flag", False):
            run_args.append(f"--RngRun={seed}")

        if run_cmd:
            argv = render_argv(list(run_cmd), params=params, seed=seed)
            unresolved = [a for a in argv if "{param_" in a]
            if unresolved:
                raise AdapterError(
                    "run.cmd references unknown parameters: " + ", ".join(unresolved)
                )
        else:
            prefix = f"{{WORKSPACE}}/{subdir}/" if subdir else "{WORKSPACE}/"
            argv = [f"{prefix}{binary}", *run_args]
        files: dict[str, str] = {}
        if params.get("config"):  # optional JSON/TOML-ish payload for the program
            import json

            files["ns3_config.json"] = json.dumps(params["config"], indent=2, sort_keys=True)
        env = {"NSAAS_NS3_TARGET": target or binary}
        for key, value in (params.get("run_env") or {}).items():
            env[str(key)] = str(value)
        return RunPlan(
            argv=argv,
            cwd=str(params.get("run_cwd") or "{SLOT_DIR}"),
            setup_cmd=params.get("run_setup_cmd") or None,
            teardown_cmd=params.get("run_teardown_cmd") or None,
            setup_timeout_sec=int(params.get("run_setup_timeout_sec") or 300),
            teardown_timeout_sec=int(params.get("run_teardown_timeout_sec") or 120),
            env=env,
            files_to_write=files,
            collect_globs=["metrics.json", "results.json", "*.csv", "*.txt", "stdout.log", "stderr.log"],
            timeout_sec=int(params.get("run_timeout_sec") or params.get("timeout_sec", 3600) or 3600),
            nice_level=int(params.get("nice_level", 0) or 0),
        )

    def parse_metrics(
        self, slot_result_dir: Path, exit_code: int, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        metrics = parse_outputs(
            Path(slot_result_dir),
            exit_code,
            json_files=("metrics.json", "results.json"),
            csv_files=("metrics.csv", "results.csv"),
        )
        return apply_extract(
            Path(slot_result_dir), metrics, (params or {}).get("metrics_extract")
        )
