"""M5A.1: build fingerprint, snapshot excludes, non-destructive deploy merge."""

from __future__ import annotations

import itertools
from pathlib import Path

from adapters.ns3 import NS3Adapter
from control_plane.models import FingerprintSpec
from control_plane.service import ClusterService
from control_plane.snapshot import compute_tree_hash, iter_sources
from control_plane.spec import parse_spec
from tests.conftest import create_experiment, create_snapshot

TREE = "a" * 64


# ---------------------------------------------------------------------------
# build fingerprint
# ---------------------------------------------------------------------------
_SEQ = itertools.count()


def _plan(service: ClusterService, db, clock, params: dict) -> object:
    exp_id, group_id = create_experiment(
        db, clock, name=f"fp{next(_SEQ)}", sim_type="ns3", tree_hash=TREE, params=params
    )
    create_snapshot(db, TREE, sim_type="ns3")
    group = db.get_group(group_id)
    experiment = db.get_experiment(exp_id)
    assert group is not None and experiment is not None
    return service._build_plan_for(group, experiment, NS3Adapter())


def test_build_fingerprint_changes_with_build_block(service: ClusterService, db, clock) -> None:
    base = _plan(service, db, clock, {"target": "scratch/x"})
    variants = {
        "build_cmd": {"target": "scratch/x", "build_cmd": ["make", "-j", "{JOBS}"]},
        "configure_cmd": {"target": "scratch/x", "configure_cmd": ["cmake", "-S", "."]},
        "pre_build_cmd": {"target": "scratch/x", "pre_build_cmd": "echo hi"},
        "build_cores": {"target": "scratch/x", "build_cores": 2},
        "subdir": {"target": "scratch/x", "subdir": "ns-3"},
    }
    for name, params in variants.items():
        plan = _plan(service, db, clock, params)
        assert plan.build_fingerprint != base.build_fingerprint, name
        assert len(plan.build_fingerprint) == 64


def test_build_fingerprint_is_stable_for_identical_inputs(service: ClusterService, db, clock) -> None:
    a = _plan(service, db, clock, {"target": "scratch/x"})
    b = _plan(service, db, clock, {"target": "scratch/x"})
    assert a.build_fingerprint == b.build_fingerprint


def test_artifact_build_hash_includes_fingerprint(service: ClusterService) -> None:
    base = service.artifact_build_hash("t" * 64, "ns3", "debug", "linux/amd64/glibc-2.35", "fp-a")
    other = service.artifact_build_hash("t" * 64, "ns3", "debug", "linux/amd64/glibc-2.35", "fp-b")
    assert base != other
    # defaults stay backwards compatible
    assert service.artifact_build_hash("t" * 64, "ns3", "debug", "sig") == service.artifact_build_hash(
        "t" * 64, "ns3", "debug", "sig", ""
    )


# ---------------------------------------------------------------------------
# fingerprint.exclude
# ---------------------------------------------------------------------------
def _repo(tmp_path: Path) -> Path:
    (tmp_path / "src").mkdir(parents=True)
    (tmp_path / "src" / "main.cc").write_text("int main(){}\n")
    (tmp_path / "gen").mkdir()
    (tmp_path / "gen" / "et_def.pb.cc").write_text("// generated 29\n")
    (tmp_path / "gen" / "et_def.pb.h").write_text("// generated 29\n")
    return tmp_path


def test_fingerprint_exclude_removes_files_from_hash_and_pack(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    plain = FingerprintSpec(include=["**/*"], exclude=[])
    filtered = FingerprintSpec(include=["**/*"], exclude=["gen/et_def.pb.*"])

    _h_plain, files_plain = compute_tree_hash(repo, plain)
    _h_filtered, files_filtered = compute_tree_hash(repo, filtered)
    assert {r for r, _ in files_plain} == {"src/main.cc", "gen/et_def.pb.cc", "gen/et_def.pb.h"}
    assert {r for r, _ in files_filtered} == {"src/main.cc"}

    # Changing the generated file must not move the filtered tree hash.
    (repo / "gen" / "et_def.pb.cc").write_text("// generated 312\n")
    h_again, _ = compute_tree_hash(repo, filtered)
    assert h_again == _h_filtered


def test_spec_parses_fingerprint_block() -> None:
    spec = parse_spec(
        """
name: ccl
sim_type: ns3
fingerprint:
  exclude:
    - "extern/graph_frontend/chakra/et_def/et_def.pb.*"
matrix:
  x: [1]
"""
    )
    assert spec.fingerprint_exclude == ["extern/graph_frontend/chakra/et_def/et_def.pb.*"]


def test_iter_sources_honours_exclude(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    spec = FingerprintSpec(include=["**/*"], exclude=["gen/**"])
    assert [r for r, _ in iter_sources(repo, spec)] == ["src/main.cc"]


# ---------------------------------------------------------------------------
# deploy config merge
# ---------------------------------------------------------------------------
def _merge():
    namespace: dict = {}
    exec(compile(__import__("cli.deploy", fromlist=["MERGE_CONFIG_SRC"]).MERGE_CONFIG_SRC, "<merge>", "exec"), namespace)
    return namespace["merge_config"]


def test_merge_config_is_set_if_missing_by_default() -> None:
    merge_config = _merge()
    text = "node_id: n1\nmax_total_workspaces: 42\ndisk_floor_gb: 15\n"
    updates = {"max_total_workspaces": "6", "max_cached_artifacts": "10", "keep_failed_slots": "5"}
    out = merge_config(text, updates)
    assert "max_total_workspaces: 42" in out          # manual value preserved
    assert "max_cached_artifacts: 10" in out          # missing key added
    assert "keep_failed_slots: 5" in out
    assert "disk_floor_gb: 15" in out                 # untouched key


def test_merge_config_force_overrides() -> None:
    merge_config = _merge()
    text = "node_id: n1\nmax_total_workspaces: 42\n"
    out = merge_config(text, {"max_total_workspaces": "6"}, force=True)
    assert "max_total_workspaces: 6" in out
    assert "42" not in out


def test_merge_config_ignores_nested_lookalike_keys() -> None:
    merge_config = _merge()
    text = "node_id: n1\n# max_total_workspaces: 1\n"
    out = merge_config(text, {"max_total_workspaces": "6"})
    assert "\nmax_total_workspaces: 6" in out


def test_fingerprint_exclude_is_preserved_on_the_worker(service: ClusterService, db, clock) -> None:
    """Excluded generated files must not be hashed *and* must survive sync."""
    plan = _plan(
        service,
        db,
        clock,
        {
            "target": "scratch/x",
            "fingerprint_exclude": ["extern/graph_frontend/chakra/et_def/et_def.pb.*"],
            "preserve_paths": ["build"],
        },
    )
    assert "build" in plan.preserve_paths
    assert "extern/graph_frontend/chakra/et_def/et_def.pb.*" in plan.preserve_paths
