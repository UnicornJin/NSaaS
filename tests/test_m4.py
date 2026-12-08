"""Milestone 4: GC, live log chunks, parquet export, deploy guard, join files."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest
from control_plane.app import create_app
from control_plane.config import Settings
from fastapi.testclient import TestClient
from tests.conftest import create_snapshot

AUTH = {"Authorization": "Bearer test-token"}


@pytest.fixture()
def client(settings: Settings):
    app = create_app(settings)
    with TestClient(app) as test_client:
        yield test_client


# ---------------------------------------------------------------------------
# live logs
# ---------------------------------------------------------------------------
def test_log_chunks_are_appendable_and_offset_addressable(client: TestClient) -> None:
    slot = "slot_live1"
    first = client.post(
        f"/api/v1/workers/node-a/slots/{slot}/log_chunk",
        json={"stream": "stdout", "data": "line one\n"},
        headers=AUTH,
    )
    assert first.status_code == 200
    offset = first.json()["next_offset"]

    client.post(
        f"/api/v1/workers/node-a/slots/{slot}/log_chunk",
        json={"stream": "stdout", "data": "line two\n"},
        headers=AUTH,
    )

    head = client.get(f"/api/v1/slots/{slot}/logs", params={"offset": 0}, headers=AUTH).json()
    assert head["data"] == "line one\nline two\n"
    assert head["next_offset"] == 18
    assert head["status"] == "UNKNOWN"  # no DB slot row, still streamable

    tail = client.get(f"/api/v1/slots/{slot}/logs", params={"offset": offset}, headers=AUTH).json()
    assert tail["data"] == "line two\n"
    assert tail["offset"] == offset

    finished = client.get(f"/api/v1/slots/{slot}/logs", headers=AUTH)
    assert finished.status_code == 200
    assert finished.text == "line one\nline two\n"


def test_log_chunk_rejects_bad_stream(client: TestClient) -> None:
    response = client.post(
        "/api/v1/workers/node-a/slots/slot_x/log_chunk",
        json={"stream": "stdin", "data": "nope"},
        headers=AUTH,
    )
    assert response.status_code == 422


def test_build_log_endpoint(client: TestClient, settings: Settings) -> None:
    db = client.app.state.db
    store = client.app.state.store
    build_hash = "b" * 64
    create_snapshot(db, "0" * 64, sim_type="days")
    store.put_bytes("builds/x.log", b"compiling...\ndone\n")
    db.execute(
        """INSERT INTO artifacts (build_hash, tree_hash, sim_type, build_profile, env_sig,
               strategy, status, builder_node_id, object_path, build_log_path,
               reserved_cpu, reserved_mem_mb, created_at, updated_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (build_hash, "0" * 64, "days", "release", "linux/amd64/glibc-2.35",
         "builder_distribute", "FAILED", "node-b", None, "builds/x.log", 0, 0, 0.0, 0.0),
    )
    info = client.get(f"/api/v1/builds/{build_hash}", headers=AUTH).json()
    assert info["status"] == "FAILED"

    log = client.get(f"/api/v1/builds/{build_hash}/log", headers=AUTH)
    assert log.status_code == 200
    assert "compiling" in log.text
    assert client.get("/api/v1/builds/" + "c" * 64 + "/log", headers=AUTH).status_code == 404


# ---------------------------------------------------------------------------
# parquet export
# ---------------------------------------------------------------------------
def test_parquet_export_schema(tmp_path: Path) -> None:
    import pyarrow.parquet as pq
    from cli.main import _write_parquet

    summary = {
        "exp_id": "exp_1",
        "name": "demo",
        "sim_type": "days",
        "tree_hash": "a" * 64,
        "stream_key": "mac:main",
        "git_commit": "deadbeef",
        "origin_host": "dev-seat",
        "groups": [
            {
                "group_id": "grp_1",
                "status": "SUCCEEDED",
                "cached_from_id": None,
                "seed": 5,
                "params": {"tag": "x", "nodes": 2, "run_args": ["--mb", "64"]},
                "metrics": {"slots": {"0": {"mbps": 2018.0, "duration_sec": 0.127, "nodes": 2}}},
                "slots": [
                    {"slot_id": "slot_1", "rank": 0, "node_id": "node-a", "status": "SUCCEEDED", "exit_code": 0},
                ],
            }
        ],
    }
    path = _write_parquet(summary, tmp_path / "metrics.parquet")
    table = pq.read_table(path)
    rows = table.to_pylist()
    assert table.num_rows == 1
    row = rows[0]
    for column in ("exp_id", "group_id", "status", "cached_from_id", "seed", "tree_hash",
                   "stream_key", "git_commit", "origin_host", "duration_sec", "nodes"):
        assert column in row, column
    assert row["param_tag"] == "x"
    assert row["param_nodes"] == 2
    assert json.loads(row["param_run_args"]) == ["--mb", "64"]
    assert row["metric_mbps"] == 2018.0
    assert row["duration_sec"] == 0.127
    assert row["nodes"] == "node-a"


# ---------------------------------------------------------------------------
# deploy guard
# ---------------------------------------------------------------------------
def _git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "t"], cwd=repo, check=True)
    (repo / "a.txt").write_text("1\n")
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-qm", "one"], cwd=repo, check=True)
    return repo


def test_deploy_guard_accepts_fast_forward(tmp_path: Path) -> None:
    from cli.deploy import current_commit, guard

    repo = _git_repo(tmp_path)
    old = current_commit(repo)
    (repo / "a.txt").write_text("2\n")
    subprocess.run(["git", "commit", "-qam", "two"], cwd=repo, check=True)
    new = current_commit(repo)

    warnings = guard(deployed_commit=old, head=new, root=repo, force=False, allow_dirty=False)
    assert warnings == []


def test_deploy_guard_rejects_behind_and_diverged(tmp_path: Path) -> None:
    from cli.deploy import DeployError, current_commit, guard

    repo = _git_repo(tmp_path)
    old = current_commit(repo)
    (repo / "a.txt").write_text("2\n")
    subprocess.run(["git", "commit", "-qam", "two"], cwd=repo, check=True)
    new = current_commit(repo)

    # Deployed is ahead of local HEAD -> refuse.
    with pytest.raises(DeployError, match="BEHIND"):
        guard(deployed_commit=new, head=old, root=repo, force=False, allow_dirty=False)

    # --force downgrades it to a warning.
    warnings = guard(deployed_commit=new, head=old, root=repo, force=True, allow_dirty=False)
    assert any("--force" in w for w in warnings)

    # Diverged history.
    subprocess.run(["git", "checkout", "-q", "-b", "other", old], cwd=repo, check=True)
    (repo / "b.txt").write_text("x\n")
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-qm", "diverge"], cwd=repo, check=True)
    diverged = current_commit(repo)
    with pytest.raises(DeployError):
        guard(deployed_commit=new, head=diverged, root=repo, force=False, allow_dirty=False)


def test_deploy_guard_rejects_dirty_tree(tmp_path: Path) -> None:
    from cli.deploy import DeployError, current_commit, guard

    repo = _git_repo(tmp_path)
    head = current_commit(repo)
    (repo / "a.txt").write_text("dirty\n")

    with pytest.raises(DeployError, match="uncommitted"):
        guard(deployed_commit=head, head=head, root=repo, force=False, allow_dirty=False)
    warnings = guard(deployed_commit=head, head=head, root=repo, force=False, allow_dirty=True)
    assert any("--allow-dirty" in w for w in warnings)


# ---------------------------------------------------------------------------
# join: config + service files
# ---------------------------------------------------------------------------
def test_join_writes_worker_config_and_systemd_unit(tmp_path: Path, monkeypatch) -> None:
    from cli import join

    monkeypatch.setattr(join, "WORKER_CONFIG", tmp_path / "worker.yaml")
    monkeypatch.setattr(join, "SYSTEMD_DIR", tmp_path / "systemd")
    monkeypatch.setattr(join, "SYSTEMD_UNIT", tmp_path / "systemd" / "nsaas-worker.service")

    path = join.write_worker_config(
        node_id="node-a",
        control="http://node-a:8080",
        token="tok",
        tier="ephemeral",
        fabrics={"tailscale": "100.1.2.3"},
        simulators=["mock"],
        reserve_cpu=2,
        reserve_mem=4096,
        disk_floor=20,
        nice=10,
        max_build_streams=2,
        max_cached_artifacts=3,
    )
    import yaml

    payload = yaml.safe_load(path.read_text())
    assert payload["node_id"] == "node-a"
    assert payload["tier"] == "ephemeral"
    assert payload["fabrics"] == {"tailscale": "100.1.2.3"}
    assert payload["max_build_streams"] == 2
    assert path.stat().st_mode & 0o777 == 0o600

    unit = join.write_systemd_unit(tmp_path / "bin" / "nsaas-worker", path)
    text = unit.read_text()
    assert "ExecStart=" in text
    assert "nsaas-worker" in text
    assert "--config" in text


def test_join_fabric_parsing() -> None:
    from cli.join import detect_fabrics

    assert detect_fabrics(["rack-lan=198.51.100.1", "tailscale=100.1.1.1"]) == {
        "rack-lan": "198.51.100.1",
        "tailscale": "100.1.1.1",
    }
    with pytest.raises(ValueError):
        detect_fabrics(["bogus"])


# ---------------------------------------------------------------------------
# dashboard
# ---------------------------------------------------------------------------
def test_dashboard_is_public_and_complete(client: TestClient) -> None:
    response = client.get("/")
    assert response.status_code == 200
    body = response.text
    for marker in ("Cluster overview", "Experiments", "nsaas.token", "/api/v1/experiments", "logbox"):
        assert marker in body


def test_experiments_list_endpoint(client: TestClient) -> None:
    spec = "name: dash\nsim_type: mock\nmatrix:\n  tag: [a]\n"
    client.post("/api/v1/experiments", json={"spec_yaml": spec}, headers=AUTH)
    listing = client.get("/api/v1/experiments", headers=AUTH).json()
    assert listing
    assert {"exp_id", "name", "sim_type", "counts", "origin_host"} <= set(listing[0])
