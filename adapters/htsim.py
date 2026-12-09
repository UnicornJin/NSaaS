"""``htsim`` adapter (``on_worker_incremental``).

htsim is a Makefile-based C++ simulator that ships several sub-binaries
(``htsim_roce``, ``htsim_ndp``, ...) and is driven by ``.topo`` / ``.cm``
configuration files. The adapter renders those files into the slot directory and
launches the selected binary there.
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
    "obj/**",
    "**/*.o",
    "**/*.a",
    "**/CMakeFiles/**",
    "**/*.pcap",
]

DEFAULT_BINARIES = ("htsim_roce", "htsim_ndp", "htsim_tcp", "htsim")


class HTSimAdapter:
    name = "htsim"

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
        subdir = str(profile or "").strip("/")
        jobs = max(1, jobs)
        target = subdir or "all"
        script = (
            "set -eu\n"
            + (f"cd {shlex.quote(subdir)}\n" if subdir else "")
            + f"make -j{{JOBS}} {shlex.quote(target)}\n"
        )
        preserve = ["build", "obj"]
        if subdir:
            preserve += [f"{subdir}/build", f"{subdir}/obj"]
        return BuildPlan(
            strategy="on_worker_incremental",
            repo_id=snapshot.repo_id,
            tree_hash=snapshot.tree_hash,
            stream_key=snapshot.stream_key,
            build_profile=profile,
            compile_cmd=["/bin/sh", "-c", script],
            env={"MAKEFLAGS": ""},
            preserve_paths=preserve,
            build_cores=4,
            build_mem_mb=2048,
            artifact_globs=["**/htsim_*"],
        )

    def materialize_slot(self, params: dict[str, Any], seed: int, slot_ctx: SlotContext) -> RunPlan:
        binary = str(params.get("binary", "htsim_roce")).strip()
        if not binary or "/" in binary:
            raise AdapterError(f"`binary` must be a bare htsim binary name, got {binary!r}")
        subdir = str(params.get("subdir", "")).strip("/")
        build_dir = str(params.get("build_dir", "build")).strip("/")

        files: dict[str, str] = {}
        argv: list[str] = []
        binary_path = "/".join(p for p in (subdir, build_dir, binary) if p)
        argv.append(f"{{WORKSPACE}}/{binary_path}")

        topo = self._payload(params, "topo", "topo_lines")
        if topo is not None:
            name = f"{binary}.topo"
            files[name] = topo
            argv += [params.get("topo_flag", "-topo"), name]

        cm = self._payload(params, "cm", "cm_lines")
        if cm is not None:
            name = f"{binary}.cm"
            files[name] = cm
            argv += [params.get("cm_flag", "-cm"), name]

        argv += [str(a) for a in params.get("args", [])]
        if params.get("seed_flag", True):
            argv += [params.get("seed_flag_name", "-seed"), str(seed)]

        return RunPlan(
            argv=argv,
            cwd="{SLOT_DIR}",
            env={"NSAAS_HTSIM_BIN": binary},
            files_to_write=files,
            collect_globs=["metrics.json", "results.json", "*.csv", "*.dat", "stdout.log", "stderr.log"],
            timeout_sec=int(params.get("timeout_sec", 3600) or 3600),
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

    @staticmethod
    def _payload(params: dict[str, Any], single: str, lines_key: str) -> str | None:
        lines = params.get(lines_key)
        if isinstance(lines, list) and lines:
            return "\n".join(str(line) for line in lines) + "\n"
        text = params.get(single)
        if isinstance(text, str) and text.strip():
            return text if text.endswith("\n") else text + "\n"
        return None
