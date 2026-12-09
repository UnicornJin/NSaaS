"""``days`` adapter (Rust/Cargo, default ``builder_distribute``).

Two execution shapes:

* **single node, multi-threaded** — ``gang_size = 1`` and ``cores_per_slot =
  params.threads`` so the scheduler reserves the whole thread budget.
* **cross-node distributed** — ``gang_size = params.nodes`` on ``rack-lan``,
  one TCP port probed per rank. Each slot receives the cluster manifest three
  ways so any ``days`` integration style works out of the box:

  - environment: ``NSAAS_RANK``, ``NSAAS_WORLD_SIZE``, ``NSAAS_LISTEN_ADDR``,
    ``NSAAS_PEERS_JSON``
  - files: ``{SLOT_DIR}/cluster_manifest.json`` (and ``nsaas_peers.json``)
  - optional TOML template (``config_toml``) with ``{RANK}``, ``{WORLD_SIZE}``,
    ``{LISTEN_ADDR}``, ``{PEERS_JSON}``, ``{MANIFEST_PATH}`` placeholders

The Go worker stays simulator-agnostic: everything below is rendered by the
Control Plane into a declarative ``BuildPlan`` / ``RunPlan``.
"""

from __future__ import annotations

import json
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

DEFAULT_EXCLUDES = ["target/**", "**/*.rlib", "**/*.rmeta", ".git/**", "**/*.pcap"]

# Cargo release artifacts live next to the binary; keep the glob shallow so the
# packaged artifact stays small (binary + .d + shared libs only).
DEFAULT_ARTIFACT_GLOBS = ["target/release/*"]

DEFAULT_CONFIG_TOML = """# rendered by the NSaaS days adapter
rank = {RANK}
world_size = {WORLD_SIZE}
listen = "{LISTEN_ADDR}"
peers_json = '''{PEERS_JSON}'''
manifest = "{MANIFEST_PATH}"
"""


def _render(template: str, values: dict[str, str]) -> str:
    out = template
    for key, value in values.items():
        out = out.replace("{" + key + "}", value)
    return out


class DaysAdapter:
    name = "days"

    # -- fingerprint / resources -------------------------------------------
    def fingerprint_rules(self) -> FingerprintSpec:
        return FingerprintSpec(include=["**/*"], exclude=list(DEFAULT_EXCLUDES))

    def plan_resources(self, params: dict[str, Any]) -> GangResourceSpec:
        nodes = int(params.get("nodes", 1) or 1)
        if nodes < 1:
            raise AdapterError("nodes must be >= 1")
        threads = int(params.get("threads", 1) or 1)
        if threads < 1:
            raise AdapterError("threads must be >= 1")
        if nodes == 1:
            cores = threads
        else:
            cores = max(1, int(params.get("cores", 1) or 1))
        fabric = params.get("fabric")
        if nodes > 1 and not fabric:
            fabric = "rack-lan"
        return GangResourceSpec(
            gang_size=nodes,
            cores_per_slot=cores,
            mem_mb_per_slot=max(256, int(params.get("mem_mb", 2048) or 2048)),
            required_fabric=fabric if nodes > 1 else None,
            required_os=str(params.get("os", "linux")),
            ports_needed=1 if nodes > 1 else 0,
        )

    # -- build --------------------------------------------------------------
    def make_build_plan(self, snapshot: SnapshotMeta, profile: str, jobs: int) -> BuildPlan:
        cargo_profile = "release" if profile in {"", "release", "default"} else profile
        args = [f"--{cargo_profile}"] if cargo_profile != "release" else ["--release"]
        script = f"cargo build -j {{JOBS}} {' '.join(shlex.quote(a) for a in args)}"
        return BuildPlan(
            strategy="builder_distribute",
            repo_id=snapshot.repo_id,
            tree_hash=snapshot.tree_hash,
            stream_key=snapshot.stream_key,
            build_profile=profile,
            compile_cmd=["/bin/sh", "-c", script],
            env={"CARGO_TERM_COLOR": "never"},
            preserve_paths=["target"],
            build_cores=8,
            build_mem_mb=6144,
            artifact_globs=list(DEFAULT_ARTIFACT_GLOBS),
        )

    # -- run ----------------------------------------------------------------
    def materialize_slot(self, params: dict[str, Any], seed: int, slot_ctx: SlotContext) -> RunPlan:
        binary = str(params.get("binary", "days")).strip()
        if not binary or "/" in binary:
            raise AdapterError(f"`binary` must be a bare Cargo binary name, got {binary!r}")

        strategy = str(params.get("strategy") or "builder_distribute")
        base = "{ARTIFACT_DIR}" if strategy == "builder_distribute" else "{WORKSPACE}"
        argv = [f"{base}/target/release/{binary}", *[str(a) for a in params.get("args", [])]]
        env: dict[str, str] = {"NSAAS_RANK": str(slot_ctx.rank), "NSAAS_WORLD_SIZE": str(slot_ctx.gang_size)}
        files: dict[str, str] = {}

        if slot_ctx.gang_size > 1:
            port = slot_ctx.ports[0] if slot_ctx.ports else 0
            listen = f"{slot_ctx.fabric_ip}:{port}"
            peers = [
                {"rank": entry.rank, "node_id": entry.node_id, "ip": entry.ip, "port": entry.ports[0] if entry.ports else 0}
                for entry in slot_ctx.cluster_manifest
            ]
            peers_json = json.dumps(peers, sort_keys=True)
            manifest_json = json.dumps(
                {
                    "group_id": slot_ctx.slot_id.split(":")[0],
                    "rank": slot_ctx.rank,
                    "world_size": slot_ctx.gang_size,
                    "fabric": params.get("fabric", "rack-lan"),
                    "listen": listen,
                    "peers": peers,
                },
                indent=2,
                sort_keys=True,
            )
            env.update(
                {
                    "NSAAS_LISTEN_ADDR": listen,
                    "NSAAS_PEERS_JSON": peers_json,
                    "NSAAS_MANIFEST": "cluster_manifest.json",
                }
            )
            if slot_ctx.rank > 0 and peers:
                root = next((peer for peer in peers if peer["rank"] == 0), peers[0])
                env["NSAAS_CONNECT_ADDR"] = f"{root['ip']}:{root['port']}"
            files["cluster_manifest.json"] = manifest_json
            files["nsaas_peers.json"] = peers_json

            template = params.get("config_toml")
            if isinstance(template, str) and template.strip():
                files[str(params.get("config_toml_name", "days.toml"))] = _render(
                    template,
                    {
                        "RANK": str(slot_ctx.rank),
                        "WORLD_SIZE": str(slot_ctx.gang_size),
                        "LISTEN_ADDR": listen,
                        "PEERS_JSON": peers_json,
                        "MANIFEST_PATH": "cluster_manifest.json",
                    },
                )

        return RunPlan(
            argv=argv,
            cwd="{SLOT_DIR}",
            env=env,
            files_to_write=files,
            collect_globs=["metrics.json", "results.json", "*.csv", "*.json", "stdout.log", "stderr.log"],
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
