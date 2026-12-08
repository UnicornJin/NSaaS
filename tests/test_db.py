"""SQLite layer: schema, WAL mode, reservations, command queue claims."""

from __future__ import annotations

from control_plane.db import Database
from tests.conftest import node_register


def test_schema_tables_and_wal(db: Database) -> None:
    names = {r["name"] for r in db.query("SELECT name FROM sqlite_master WHERE type='table'")}
    expected = {
        "nodes",
        "snapshots",
        "artifacts",
        "experiments",
        "task_groups",
        "task_slots",
        "worker_commands",
    }
    assert expected <= names
    assert db.query_one("PRAGMA journal_mode")["journal_mode"].lower() == "wal"
    assert db.query_one("PRAGMA foreign_keys")["foreign_keys"] == 1


def test_node_upsert_and_reservation_floor(db: Database, clock) -> None:
    db.upsert_node(node_register(cpu_total=8, mem_total_mb=8192, reserve_cpu=2, reserve_mem_mb=1024), clock())
    node = db.node_dict(db.get_node("node-a"))
    assert node["cpu_free"] == 6
    assert node["mem_free_mb"] == 7168

    db.adjust_reservation("node-a", 4, 4096)
    node = db.node_dict(db.get_node("node-a"))
    assert node["cpu_reserved"] == 4
    assert node["mem_reserved_mb"] == 4096

    db.adjust_reservation("node-a", -99, -99999)
    node = db.node_dict(db.get_node("node-a"))
    assert node["cpu_reserved"] == 0
    assert node["mem_reserved_mb"] == 0


def test_command_claims_are_exclusive(db: Database, clock) -> None:
    db.upsert_node(node_register(), clock())
    db.enqueue_command("node-a", "RESERVE_LEASE", {"lease_id": "l1"}, clock())
    db.enqueue_command("node-a", "START_SLOT", {"slot_id": "s1"}, clock())

    first = db.claim_commands("node-a", 10, clock())
    second = db.claim_commands("node-a", 10, clock())
    assert len(first) == 2
    assert second == []
    assert {c["kind"] for c in first} == {"RESERVE_LEASE", "START_SLOT"}


def test_stale_node_detection(db: Database, clock) -> None:
    db.upsert_node(node_register(node_id="a"), clock())
    db.upsert_node(node_register(node_id="b"), clock())
    clock.advance(20)
    db.touch_heartbeat("b", "ONLINE", 32, 128000, 400, "test", clock())
    clock.advance(15)
    assert db.stale_nodes(clock() - 20) == ["a"]
