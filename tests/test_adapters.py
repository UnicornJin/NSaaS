"""ns3 / htsim / cmake adapter rendering and metric parsing."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from adapters.base import AdapterError
from adapters.cmake import CMakeAdapter
from adapters.htsim import HTSimAdapter
from adapters.metrics import parse_outputs
from adapters.ns3 import NS3Adapter
from control_plane.models import SlotContext, SnapshotMeta

SNAPSHOT = SnapshotMeta(
    tree_hash="a" * 64,
    repo_id="demo",
    sim_type="ns3",
    stream_key="dev-seat:main",
    origin_host="dev-seat",
    origin_path="/tmp/demo",
)


def _ctx() -> SlotContext:
    return SlotContext(slot_id="slot_1", rank=0, gang_size=1, node_id="node-a", fabric_ip="198.51.100.1")


# ---------------------------------------------------------------------------
# ns-3
# ---------------------------------------------------------------------------
def test_ns3_build_plan_is_incremental_and_preserves_state() -> None:
    plan = NS3Adapter().make_build_plan(SNAPSHOT, "default", jobs=8)
    script = plan.compile_cmd[-1]
    assert plan.compile_cmd[:2] == ["/bin/sh", "-c"]
    assert "./ns3 configure" in script
    assert "[ ! -d build ]" in script, "configure must only run when build/ is absent"
    assert "./ns3 build" in script and "-j {JOBS}" in script
    assert plan.preserve_paths == ["build", "cmake-cache"]
    assert plan.strategy == "on_worker_incremental"


def test_ns3_cmake_builder_escape_hatch() -> None:
    plan = NS3Adapter().make_build_plan(SNAPSHOT, "cmake", jobs=4)
    script = plan.compile_cmd[-1]
    assert "cmake -S . -B build -G Ninja" in script
    assert "cmake --build build -j {JOBS}" in script
    assert "build" in plan.preserve_paths


def test_ns3_run_plan_isolates_slot_dir() -> None:
    plan = NS3Adapter().materialize_slot(
        {"target": "scratch/wan-sim", "run_args": ["--verbose"], "attributes": {"ns3::TcpL4Protocol::SocketType": "TcpCubic"}},
        seed=7,
        slot_ctx=_ctx(),
    )
    assert plan.argv[0] == "{WORKSPACE}/build/scratch/wan-sim"
    assert "--verbose" in plan.argv
    assert "--ns3::TcpL4Protocol::SocketType=TcpCubic" in plan.argv
    assert plan.cwd == "{SLOT_DIR}"
    assert "metrics.json" in plan.collect_globs


def test_ns3_requires_target() -> None:
    with pytest.raises(AdapterError):
        NS3Adapter().materialize_slot({}, 0, _ctx())


# ---------------------------------------------------------------------------
# htsim
# ---------------------------------------------------------------------------
def test_htsim_renders_topo_and_cm() -> None:
    plan = HTSimAdapter().materialize_slot(
        {
            "binary": "htsim_roce",
            "topo_lines": ["1 2 100G", "2 3 100G"],
            "cm": "1 2 0.5\n",
            "args": ["-end", "100000"],
        },
        seed=3,
        slot_ctx=_ctx(),
    )
    assert plan.argv[0] == "{WORKSPACE}/build/htsim_roce"
    assert "-topo" in plan.argv and "htsim_roce.topo" in plan.argv
    assert "-cm" in plan.argv and "htsim_roce.cm" in plan.argv
    assert plan.files_to_write["htsim_roce.topo"] == "1 2 100G\n2 3 100G\n"
    assert plan.files_to_write["htsim_roce.cm"] == "1 2 0.5\n"
    assert "-seed" in plan.argv and "3" in plan.argv


def test_htsim_subdir_and_binary_path() -> None:
    plan = HTSimAdapter().materialize_slot(
        {"binary": "htsim_ndp", "subdir": "datacenter", "build_dir": "bin", "seed_flag": False},
        0,
        _ctx(),
    )
    assert plan.argv[0] == "{WORKSPACE}/datacenter/bin/htsim_ndp"


def test_htsim_requires_bare_binary() -> None:
    with pytest.raises(AdapterError):
        HTSimAdapter().materialize_slot({"binary": "../evil"}, 0, _ctx())


def test_htsim_build_plan_uses_make() -> None:
    plan = HTSimAdapter().make_build_plan(SNAPSHOT, "datacenter", jobs=16)
    script = plan.compile_cmd[-1]
    assert "make -j{JOBS} datacenter" in script
    assert "build" in plan.preserve_paths and "obj" in plan.preserve_paths


# ---------------------------------------------------------------------------
# cmake (M2 fixture adapter)
# ---------------------------------------------------------------------------
def test_cmake_build_and_run_plan() -> None:
    adapter = CMakeAdapter()
    plan = adapter.make_build_plan(SNAPSHOT, "Release", jobs=2)
    script = plan.compile_cmd[-1]
    assert "cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release" in script
    assert "cmake --build build -j {JOBS}" in script
    run = adapter.materialize_slot({"target": "simrun", "run_args": ["--n", "4"]}, 0, _ctx())
    assert run.argv == ["{WORKSPACE}/build/simrun", "--n", "4"]


# ---------------------------------------------------------------------------
# metric parsing
# ---------------------------------------------------------------------------
def test_parse_metrics_from_json(tmp_path: Path) -> None:
    (tmp_path / "metrics.json").write_text(json.dumps({"sum": 55, "modules": 10}))
    metrics = parse_outputs(tmp_path, 0)
    assert metrics["sum"] == 55
    assert metrics["ok"] is True
    assert metrics["metrics_source"] == "metrics.json"


def test_parse_metrics_from_csv(tmp_path: Path) -> None:
    (tmp_path / "metrics.csv").write_text("throughput,latency_us\n12.5,42\n")
    metrics = parse_outputs(tmp_path, 0)
    assert metrics["throughput"] == 12.5
    assert metrics["latency_us"] == 42
    assert metrics["metrics_source"] == "metrics.csv"


def test_parse_metrics_from_stdout(tmp_path: Path) -> None:
    (tmp_path / "stdout.log").write_text(
        "starting sim\navg_throughput = 9.81\np99_latency_us: 1200\nignored line\n"
    )
    metrics = parse_outputs(tmp_path, 0)
    assert metrics["avg_throughput"] == 9.81
    assert metrics["p99_latency_us"] == 1200
    assert metrics["metrics_source"] == "stdout"


def test_parse_metrics_marks_failure(tmp_path: Path) -> None:
    (tmp_path / "metrics.json").write_text(json.dumps({"sum": 1}))
    assert parse_outputs(tmp_path, 3)["ok"] is False


# ---------------------------------------------------------------------------
# days (Rust / Cargo, builder_distribute)
# ---------------------------------------------------------------------------
def test_days_single_node_requests_thread_budget() -> None:
    from adapters.days import DaysAdapter

    resources = DaysAdapter().plan_resources({"nodes": 1, "threads": 6, "mem_mb": 4096})
    assert resources.gang_size == 1
    assert resources.cores_per_slot == 6
    assert resources.required_fabric is None
    assert resources.ports_needed == 0


def test_days_distributed_requests_fabric_and_one_port() -> None:
    from adapters.days import DaysAdapter

    resources = DaysAdapter().plan_resources({"nodes": 3, "threads": 4})
    assert resources.gang_size == 3
    assert resources.required_fabric == "rack-lan"
    assert resources.ports_needed == 1


def test_days_build_plan_is_distributed_cargo() -> None:
    from adapters.days import DaysAdapter

    plan = DaysAdapter().make_build_plan(SNAPSHOT, "release", jobs=8)
    assert plan.strategy == "builder_distribute"
    assert plan.compile_cmd[0] == "/bin/sh"
    assert "cargo build -j {JOBS} --release" in plan.compile_cmd[-1]
    assert plan.preserve_paths == ["target"]
    assert plan.artifact_globs == ["target/release/*"]


def test_days_single_node_run_uses_artifact_dir() -> None:
    from adapters.days import DaysAdapter

    plan = DaysAdapter().materialize_slot(
        {"binary": "days", "args": ["--config", "x.toml"]}, seed=1, slot_ctx=_ctx()
    )
    assert plan.argv[0] == "{ARTIFACT_DIR}/target/release/days"
    assert plan.files_to_write == {}
    assert plan.cwd == "{SLOT_DIR}"


def test_days_incremental_fallback_uses_workspace() -> None:
    from adapters.days import DaysAdapter

    plan = DaysAdapter().materialize_slot(
        {"binary": "days", "strategy": "on_worker_incremental"}, seed=1, slot_ctx=_ctx()
    )
    assert plan.argv[0] == "{WORKSPACE}/target/release/days"


def test_days_gang_renders_manifest_env_and_toml() -> None:
    from adapters.days import DaysAdapter
    from control_plane.models import ClusterManifestEntry, SlotContext

    ctx = SlotContext(
        slot_id="slot_1",
        rank=1,
        gang_size=2,
        node_id="node-b",
        fabric_ip="198.51.100.2",
        ports=[19001],
        seed=9,
        cluster_manifest=[
            ClusterManifestEntry(rank=0, node_id="node-a", ip="198.51.100.1", ports=[19001]),
            ClusterManifestEntry(rank=1, node_id="node-b", ip="198.51.100.2", ports=[19001]),
        ],
    )
    plan = DaysAdapter().materialize_slot(
        {
            "binary": "days",
            "nodes": 2,
            "config_toml": 'rank = {RANK}\nworld = {WORLD_SIZE}\nlisten = "{LISTEN_ADDR}"\npeers = \'\'\'{PEERS_JSON}\'\'\'\n',
        },
        seed=9,
        slot_ctx=ctx,
    )
    assert plan.env["NSAAS_RANK"] == "1"
    assert plan.env["NSAAS_WORLD_SIZE"] == "2"
    assert plan.env["NSAAS_LISTEN_ADDR"] == "198.51.100.2:19001"
    manifest = json.loads(plan.files_to_write["cluster_manifest.json"])
    assert [p["rank"] for p in manifest["peers"]] == [0, 1]
    assert manifest["peers"][0]["ip"] == "198.51.100.1"
    assert json.loads(plan.env["NSAAS_PEERS_JSON"])[1]["node_id"] == "node-b"
    toml = plan.files_to_write["days.toml"]
    assert "rank = 1" in toml and "world = 2" in toml and '"198.51.100.2:19001"' in toml
