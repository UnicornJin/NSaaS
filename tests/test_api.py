"""HTTP surface: auth, object streaming, experiment lifecycle, logs, download."""

from __future__ import annotations

import io
import json
import zipfile

import pytest
from control_plane.app import create_app
from control_plane.config import Settings
from fastapi.testclient import TestClient

AUTH = {"Authorization": "Bearer test-token"}

SPEC = """
name: api-smoke
sim_type: mock
seed: 5
matrix:
  tag: [x, y]
  sleep_sec: [1]
  fail: [false]
"""


@pytest.fixture()
def client(settings: Settings):
    app = create_app(settings)
    with TestClient(app) as test_client:
        yield test_client


def test_healthz_is_public(client: TestClient) -> None:
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


@pytest.mark.parametrize("path", ["/api/v1/cluster/nodes", "/api/v1/cluster/version"])
def test_api_requires_bearer(client: TestClient, path: str) -> None:
    assert client.get(path).status_code == 401
    assert client.get(path, headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.get(path, headers=AUTH).status_code == 200


def test_object_roundtrip_and_traversal(client: TestClient) -> None:
    payload = b"hello-object-store"
    response = client.put(
        "/api/v1/objects/results/slot_1/result_slot_1.tar.zst", content=payload, headers=AUTH
    )
    assert response.status_code == 200
    assert response.json()["bytes"] == len(payload)

    fetched = client.get("/api/v1/objects/results/slot_1/result_slot_1.tar.zst", headers=AUTH)
    assert fetched.status_code == 200
    assert fetched.content == payload

    assert client.get("/api/v1/objects/missing.bin", headers=AUTH).status_code == 404
    assert client.put("/api/v1/objects/../escaped", content=b"x", headers=AUTH).status_code in {400, 404}


def test_experiment_submit_status_cancel(client: TestClient) -> None:
    submitted = client.post("/api/v1/experiments", json={"spec_yaml": SPEC}, headers=AUTH)
    assert submitted.status_code == 201, submitted.text
    body = submitted.json()
    assert body["group_count"] == 2

    detail = client.get(f"/api/v1/experiments/{body['exp_id']}", headers=AUTH).json()
    assert len(detail["groups"]) == 2
    assert {g["status"] for g in detail["groups"]} == {"PENDING"}

    cancelled = client.post(f"/api/v1/experiments/{body['exp_id']}/cancel", headers=AUTH)
    assert cancelled.status_code == 200
    assert cancelled.json()["cancelled_groups"] == 2

    detail = client.get(f"/api/v1/experiments/{body['exp_id']}", headers=AUTH).json()
    assert detail["status"] == "CANCELLED"


def test_submit_rejects_unknown_simulator(client: TestClient) -> None:
    response = client.post(
        "/api/v1/experiments", json={"spec_yaml": "name: bad\nsim_type: ns3\nmatrix:\n  tag: [a]\n"}, headers=AUTH
    )
    assert response.status_code == 400


def test_download_bundle(client: TestClient) -> None:
    body = client.post("/api/v1/experiments", json={"spec_yaml": SPEC}, headers=AUTH).json()
    response = client.get(f"/api/v1/experiments/{body['exp_id']}/download", headers=AUTH)
    assert response.status_code == 200
    with zipfile.ZipFile(io.BytesIO(response.content)) as bundle:
        names = set(bundle.namelist())
    assert {"summary.json", "metrics.csv"} <= names


def test_slot_logs_and_missing_slot(client: TestClient, settings: Settings) -> None:
    store = client.app.state.store
    store.put_bytes("logs/slot_x/stdout.log", b"line1\nline2\nline3\n")
    response = client.get("/api/v1/slots/slot_x/logs", headers=AUTH, params={"tail": 2})
    assert response.status_code == 200
    assert response.text.strip().splitlines() == ["line2", "line3"]
    assert client.get("/api/v1/slots/nope/logs", headers=AUTH).status_code == 404


def test_node_state_switch(client: TestClient) -> None:
    register = client.post(
        "/api/v1/workers/register",
        headers=AUTH,
        json={
            "node_id": "n1",
            "hostname": "n1",
            "roles": ["worker"],
            "tier": "stable",
            "os": "linux",
            "arch": "amd64",
            "libc_sig": "glibc-2.35",
            "fabrics": {"rack-lan": "198.51.100.1"},
            "simulators": ["mock"],
            "cpu_total": 8,
            "mem_total_mb": 8192,
            "disk_free_gb": 100,
        },
    )
    assert register.status_code == 200

    nodes = client.get("/api/v1/cluster/nodes", headers=AUTH).json()
    assert nodes[0]["node_id"] == "n1"
    assert nodes[0]["status"] == "ONLINE"

    paused = client.post("/api/v1/cluster/nodes/n1/state", headers=AUTH, json={"state": "PAUSED"})
    assert paused.status_code == 200
    assert paused.json()["status"] == "PAUSED"
    assert client.post("/api/v1/cluster/nodes/ghost/state", headers=AUTH, json={"state": "PAUSED"}).status_code == 404


def test_heartbeat_returns_commands_and_rejects_unknown(client: TestClient) -> None:
    unknown = client.post(
        "/api/v1/workers/heartbeat", headers=AUTH, json={"node_id": "ghost", "status": "ONLINE"}
    )
    assert unknown.status_code == 409

    client.post(
        "/api/v1/workers/register",
        headers=AUTH,
        json={
            "node_id": "n2",
            "hostname": "n2",
            "tier": "stable",
            "os": "linux",
            "arch": "amd64",
            "libc_sig": "glibc-2.35",
            "fabrics": {"tailscale": "198.51.100.52"},
            "simulators": ["mock"],
            "cpu_total": 8,
            "mem_total_mb": 8192,
            "disk_free_gb": 100,
        },
    )
    beat = client.post(
        "/api/v1/workers/heartbeat",
        headers=AUTH,
        json={"node_id": "n2", "status": "ONLINE", "cpu_free": 8, "mem_free_mb": 8000, "disk_free_gb": 100},
    )
    assert beat.status_code == 200
    assert beat.json()["commands"] == []


def test_snapshot_check_upload_and_patch(client: TestClient) -> None:
    tree_hash = "a" * 64
    check = client.post("/api/v1/snapshots/check", json={"tree_hash": tree_hash}, headers=AUTH)
    assert check.status_code == 200
    assert check.json()["exists"] is False

    payload = b"fake-tar-zst-bytes"
    upload = client.post(
        "/api/v1/snapshots",
        params={
            "tree_hash": tree_hash,
            "repo_id": "demo",
            "sim_type": "cmake",
            "stream_key": "dev-seat:main",
            "origin_host": "dev-seat",
            "origin_path": "/tmp/demo",
            "git_branch": "main",
            "git_commit": "deadbeef",
        },
        content=payload,
        headers=AUTH,
    )
    assert upload.status_code == 201, upload.text
    assert upload.json()["object_path"] == f"snapshots/{tree_hash}.tar.zst"

    again = client.post("/api/v1/snapshots/check", json={"tree_hash": tree_hash}, headers=AUTH)
    assert again.json()["exists"] is True
    assert again.json()["snapshot"]["git_commit"] == "deadbeef"

    stored = client.get(f"/api/v1/objects/snapshots/{tree_hash}.tar.zst", headers=AUTH)
    assert stored.content == payload

    patch = client.post(f"/api/v1/snapshots/{tree_hash}/patch", content=b"diff --git a b\n", headers=AUTH)
    assert patch.status_code == 200
    assert patch.json()["patch_path"] == f"snapshots/{tree_hash}.dirty.patch"


def test_snapshot_hash_is_validated(client: TestClient) -> None:
    bad = client.post("/api/v1/snapshots/check", json={"tree_hash": "abc"}, headers=AUTH)
    assert bad.status_code == 400


def test_build_experiment_requires_snapshot(client: TestClient) -> None:
    spec = "name: needs-src\nsim_type: cmake\nmatrix:\n  tag: [a]\n"
    response = client.post(
        "/api/v1/experiments", json={"spec_yaml": spec, "tree_hash": "b" * 64}, headers=AUTH
    )
    assert response.status_code == 400
    assert "snapshot" in response.json()["detail"]


def test_cached_groups_reach_download(client: TestClient) -> None:
    db = client.app.state.db
    body = client.post("/api/v1/experiments", json={"spec_yaml": SPEC}, headers=AUTH).json()
    exp_id = body["exp_id"]
    for group in db.groups_for_experiment(exp_id):
        db.update_group(group["group_id"], status="SUCCEEDED", finished_at=1.0)

    again = client.post("/api/v1/experiments", json={"spec_yaml": SPEC}, headers=AUTH).json()
    assert again["groups_pending"] == 0
    cached_exp = again["exp_id"]

    download = client.get(f"/api/v1/experiments/{cached_exp}/download", headers=AUTH)
    assert download.status_code == 200
    with zipfile.ZipFile(io.BytesIO(download.content)) as bundle:
        summary = json.loads(bundle.read("summary.json"))
    assert {g["status"] for g in summary["groups"]} == {"CACHED"}
    assert all(g["cached_from_id"] for g in summary["groups"])


def test_lease_ack_tolerates_null_ports() -> None:
    """The Go worker marshals a nil slice as null when no ports are needed."""
    from control_plane.models import LeaseAck

    ack = LeaseAck.model_validate({"lease_id": "lease_x", "accepted": True, "ports": None})
    assert ack.ports == []
