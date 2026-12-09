"""M5A framework: global repo_id, declarative project hooks, metric extraction."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from adapters.ns3 import NS3Adapter
from adapters.placeholders import render_argv
from control_plane.models import SlotContext, SnapshotMeta
from control_plane.service import ClusterService
from control_plane.snapshot import compute_repo_id
from control_plane.spec import parse_spec

SNAPSHOT = SnapshotMeta(
    tree_hash="a" * 64, repo_id="r", sim_type="ns3", stream_key="s", origin_host="h", origin_path="/"
)


# ---------------------------------------------------------------------------
# repo_id
# ---------------------------------------------------------------------------
def _git_repo(path: Path, remote: str | None) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=path, check=True)
    if remote:
        subprocess.run(["git", "remote", "add", "origin", remote], cwd=path, check=True)
    return path


def test_repo_id_is_globally_unique_for_same_directory_name(tmp_path: Path) -> None:
    a = _git_repo(tmp_path / "host-a" / "ns-3-dev", "git@github.com:example-org/example.git")
    b = _git_repo(tmp_path / "host-b" / "ns-3-dev", "git@github.com:someone-else/ns-3-dev.git")

    id_a = compute_repo_id(a)
    id_b = compute_repo_id(b)
    assert id_a.startswith("ns-3-dev-")
    assert id_a != id_b


def test_repo_id_stable_and_overridable(tmp_path: Path) -> None:
    repo = _git_repo(tmp_path / "proj", "https://github.com/example-org/example.git")
    assert compute_repo_id(repo) == compute_repo_id(repo)
    assert compute_repo_id(repo, "my-explicit-id") == "my-explicit-id"


def test_repo_id_falls_back_to_host_path(tmp_path: Path) -> None:
    repo = _git_repo(tmp_path / "no-remote", None)
    repo_id = compute_repo_id(repo)
    assert repo_id.startswith("no-remote-")
    assert len(repo_id.rsplit("-", 1)[-1]) == 8


# ---------------------------------------------------------------------------
# declarative spec blocks
# ---------------------------------------------------------------------------
def test_spec_merges_declarative_blocks_into_params() -> None:
    spec = parse_spec(
        """
name: ccl
sim_type: ns3
repo: ../example
repo_id: demo-project
build:
  subdir: ns-3-dev
  configure_cmd: ["./ns3", "configure"]
  build_cmd: ["./ns3", "build", "-j", "{JOBS}"]
run:
  cmd: ["{WORKSPACE}/ns-3-dev/build/scratch/x", "--algo={param_algo}"]
  cwd: "{SLOT_DIR}"
metrics_extract:
  files: ["result.json"]
  stdout:
    throughput_mbps: "Throughput:\\\\s*([0-9.]+)"
tasks:
  - { tag: t1, algo: ring }
"""
    )
    assert spec.repo_id == "demo-project"
    params = spec.expand()[0]
    assert params["subdir"] == "ns-3-dev"
    assert params["build_cmd"] == ["./ns3", "build", "-j", "{JOBS}"]
    assert params["run_cmd"][0].endswith("/scratch/x")
    assert params["metrics_extract"]["files"] == ["result.json"]


# ---------------------------------------------------------------------------
# build overrides + placeholders
# ---------------------------------------------------------------------------
def test_build_overrides_build_and_configure(service: ClusterService) -> None:
    params = {
        "subdir": "ns-3-dev",
        "configure_cmd": ["./ns3", "configure", "--enable-examples"],
        "build_cmd": ["./ns3", "build", "-j", "{JOBS}"],
    }
    plan = service._apply_build_overrides(
        NS3Adapter().make_build_plan(SNAPSHOT, "default", 8), params
    )
    script = plan.compile_cmd[-1]
    assert "cd ns-3-dev" in script
    assert "./ns3 configure --enable-examples" in script
    assert "./ns3 build -j {JOBS}" in script
    assert "[ ! -e build ]" in script  # configure stays one-shot


def test_build_override_subdir_only_wraps_default() -> None:
    svc = ClusterService.__new__(ClusterService)  # no DB needed for this helper
    plan = ClusterService._apply_build_overrides(
        svc, NS3Adapter().make_build_plan(SNAPSHOT, "default", 8), {"subdir": "sim"}
    )
    script = plan.compile_cmd[-1]
    assert script.startswith("set -eu\ncd sim\n")
    assert "./ns3 build" in script


def test_run_cmd_placeholders() -> None:
    argv = render_argv(
        ["{WORKSPACE}/bin", "--algo={param_algo}", "--seed={SEED}"],
        params={"algo": "ring"},
        seed=7,
    )
    assert argv == ["{WORKSPACE}/bin", "--algo=ring", "--seed=7"]


def test_ns3_run_cmd_and_subdir() -> None:
    ctx = SlotContext(slot_id="s1", rank=0, gang_size=1, node_id="n", fabric_ip="198.51.100.1")
    plan = NS3Adapter().materialize_slot(
        {"subdir": "ns-3-dev", "target": "scratch/x"}, seed=3, slot_ctx=ctx
    )
    assert plan.argv[0] == "{WORKSPACE}/ns-3-dev/build/scratch/x"

    custom = NS3Adapter().materialize_slot(
        {
            "run_cmd": ["{WORKSPACE}/ns-3-dev/run.sh", "--algo={param_algo}"],
            "run_cwd": "{SLOT_DIR}",
            "run_env": {"CCL_DEBUG": "1"},
            "algo": "ring",
        },
        seed=3,
        slot_ctx=ctx,
    )
    assert custom.argv[0] == "{WORKSPACE}/ns-3-dev/run.sh"
    assert custom.argv[1] == "--algo=ring"
    assert custom.env["CCL_DEBUG"] == "1"

    # Unknown {param_*} placeholders are a hard error, not a silent literal.
    import pytest
    from adapters.base import AdapterError

    with pytest.raises(AdapterError, match="unknown parameters"):
        NS3Adapter().materialize_slot(
            {"run_cmd": ["{WORKSPACE}/x", "--algo={param_missing}"]}, seed=1, slot_ctx=ctx
        )


# ---------------------------------------------------------------------------
# metric extraction
# ---------------------------------------------------------------------------
def test_metrics_extract_from_stdout_and_json(tmp_path: Path) -> None:
    (tmp_path / "stdout.log").write_text(
        "[ccl] running ring\nThroughput: 12.75 Gbps\nLatency p99 = 4.2 us\n"
    )
    (tmp_path / "result.json").write_text(json.dumps({"coll_alg": "ring", "msgs": 128}))

    adapter = NS3Adapter()
    metrics = adapter.parse_metrics(
        tmp_path,
        0,
        {
            "metrics_extract": {
                "files": ["result.json"],
                "stdout": {
                    "throughput_mbps": r"Throughput:\s*([0-9.]+)",
                    "p99_latency_us": r"p99\s*=\s*([0-9.]+)",
                },
            }
        },
    )
    assert metrics["throughput_mbps"] == 12.75
    assert metrics["p99_latency_us"] == 4.2
    assert metrics["coll_alg"] == "ring"
    assert metrics["msgs"] == 128
    assert metrics["ok"] is True


def test_metrics_extract_ignores_missing_patterns(tmp_path: Path) -> None:
    (tmp_path / "stdout.log").write_text("nothing useful\n")
    metrics = NS3Adapter().parse_metrics(
        tmp_path, 1, {"metrics_extract": {"stdout": {"x": r"X=([0-9]+)"}}}
    )
    assert "x" not in metrics
    assert metrics["ok"] is False


def test_pre_build_command_composes_with_configure(service: ClusterService) -> None:
    params = {
        "subdir": "ns-3",
        "configure_if": "cmake-cache/build.ninja",
        "pre_build_cmd": "mkdir -p .nsaas && echo shim",
        "configure_cmd": ["cmake", "-S", ".", "-B", "cmake-cache", "-Dprotobuf_DIR={WORKSPACE}/.nsaas"],
        "build_cmd": ["cmake", "--build", "cmake-cache", "-j", "{JOBS}"],
        "preserve_paths": ["cmake-cache", "build"],
    }
    plan = service._apply_build_overrides(
        NS3Adapter().make_build_plan(SNAPSHOT, "debug", 4), params
    )
    script = plan.compile_cmd[-1]
    lines = script.splitlines()
    assert lines[0] == "set -eu"
    assert lines[1] == "mkdir -p .nsaas && echo shim"       # pre-build first
    assert lines[2] == "cd ns-3"                            # then the subdir
    assert "if [ ! -e cmake-cache/build.ninja ]" in script              # configure_if honoured
    assert "-Dprotobuf_DIR={WORKSPACE}/.nsaas" in script    # worker resolves it
    assert "-j {JOBS}" in script
    assert plan.preserve_paths == ["cmake-cache", "build"]


def test_setup_and_teardown_hooks_reach_run_plan() -> None:
    from control_plane.models import SlotContext

    plan = NS3Adapter().materialize_slot(
        {
            "target": "scratch/x",
            "run_setup_cmd": "mkdir -p work",
            "run_teardown_cmd": "python3 -c 'pass'",
        },
        seed=1,
        slot_ctx=SlotContext(slot_id="s", rank=0, gang_size=1, node_id="n", fabric_ip="198.51.100.1"),
    )
    assert plan.setup_cmd == "mkdir -p work"
    assert plan.teardown_cmd == "python3 -c 'pass'"
