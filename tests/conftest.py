"""Shared fixtures for control-plane tests."""

from __future__ import annotations

import io
import tarfile
from pathlib import Path

import pytest
import zstandard
from control_plane.config import Settings
from control_plane.db import Database
from control_plane.models import NodeRegister
from control_plane.service import ClusterService
from control_plane.spec import compute_run_hash
from control_plane.store import ObjectStore


class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture()
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    cfg = Settings(data_dir=tmp_path / "data", token="test-token", store_floor_gb=0.0)
    cfg.ensure_dirs()
    return cfg


@pytest.fixture()
def db(settings: Settings) -> Database:
    database = Database(settings.db_path)
    database.initialize()
    yield database
    database.close()


@pytest.fixture()
def store(settings: Settings) -> ObjectStore:
    return ObjectStore(settings.object_root, floor_gb=0.0)


@pytest.fixture()
def service(db: Database, store: ObjectStore, settings: Settings, clock: FakeClock) -> ClusterService:
    return ClusterService(db, store, settings, clock=clock)


def node_register(node_id: str = "node-a", **overrides: object) -> NodeRegister:
    payload: dict[str, object] = {
        "node_id": node_id,
        "hostname": node_id,
        "roles": ["worker"],
        "tier": "stable",
        "os": "linux",
        "arch": "amd64",
        "libc_sig": "glibc-2.35",
        "fabrics": {"rack-lan": "198.51.100.1", "tailscale": "192.0.2.10"},
        "simulators": ["mock"],
        "cpu_total": 32,
        "mem_total_mb": 128000,
        "disk_free_gb": 400,
        "disk_floor_gb": 50,
        "reserve_cpu": 0,
        "reserve_mem_mb": 0,
        "agent_version": "test",
    }
    payload.update(overrides)
    return NodeRegister(**payload)  # type: ignore[arg-type]


def create_experiment(
    db: Database,
    clock: FakeClock,
    *,
    name: str = "unit",
    params: dict[str, object] | None = None,
    gang_size: int = 1,
    cores: int = 1,
    mem_mb: int = 256,
    fabric: str | None = None,
    sim_type: str = "mock",
    max_retries: int = 2,
    tree_hash: str = "0" * 64,
) -> tuple[str, str]:
    exp_id = f"exp_{name}"
    db.create_experiment(
        exp_id=exp_id,
        name=name,
        sim_type=sim_type,
        tree_hash=tree_hash,
        stream_key="test:main",
        build_profile="default",
        spec_yaml="name: " + name,
        created_by_host="pytest",
        now=clock(),
    )
    group_id = f"grp_{name}"
    params = params or {"tag": name, "sleep_sec": 1, "fail": False, "mem_mb": 0}
    db.create_group(
        group_id=group_id,
        exp_id=exp_id,
        run_hash=compute_run_hash(sim_type, tree_hash, "default", params, 0),
        params=params,
        seed=0,
        gang_size=gang_size,
        cores_per_slot=cores,
        mem_mb_per_slot=mem_mb,
        required_fabric=fabric,
        required_os="linux",
        now=clock(),
        max_retries=max_retries,
    )
    return exp_id, group_id


def make_tar_zst(store: ObjectStore, object_path: str, files: dict[str, str]) -> None:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name, text in files.items():
            data = text.encode("utf-8")
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    store.put_bytes(object_path, zstandard.ZstdCompressor().compress(buf.getvalue()))


def commands_of(db: Database, kind: str) -> list[dict]:
    rows = db.query("SELECT * FROM worker_commands WHERE kind=? AND status='PENDING'", (kind,))
    import json

    return [json.loads(r["payload_json"]) for r in rows]


def create_snapshot(db: Database, tree_hash: str, sim_type: str = "days") -> None:
    """Register a snapshot row (artifacts.tree_hash has an FK to snapshots)."""
    db.execute(
        """INSERT OR IGNORE INTO snapshots (tree_hash, repo_id, sim_type, stream_key,
               origin_host, origin_path, object_path, created_at)
           VALUES (?,?,?,?,?,?,?,?)""",
        (tree_hash, "test-repo", sim_type, "test:main", "pytest", "/tmp/repo",
         f"snapshots/{tree_hash}.tar.zst", 0.0),
    )
