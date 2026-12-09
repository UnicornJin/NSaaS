"""Scheduler + lease state machine + fault recovery."""

from __future__ import annotations

from control_plane.config import Settings
from control_plane.db import Database
from control_plane.models import HeartbeatRequest, LeaseAck, SlotEvent
from control_plane.service import ClusterService
from control_plane.store import ObjectStore
from tests.conftest import (
    FakeClock,
    commands_of,
    create_experiment,
    make_tar_zst,
    node_register,
)


def test_full_lease_lifecycle_success(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register())
    exp_id, group_id = create_experiment(db, clock)

    service.tick()
    group = db.get_group(group_id)
    assert group["status"] == "LEASING"
    reserves = commands_of(db, "RESERVE_LEASE")
    assert len(reserves) == 1
    assert db.node_dict(db.get_node("node-a"))["cpu_reserved"] == 1

    service.lease_ack("node-a", LeaseAck(lease_id=reserves[0]["lease_id"], accepted=True, ports=[]))
    assert db.get_group(group_id)["status"] == "RUNNING"
    starts = commands_of(db, "START_SLOT")
    assert len(starts) == 1
    assert starts[0]["run_plan"]["argv"][0] == "/bin/sh"
    assert starts[0]["run_plan"]["nice_level"] == 0

    slot_id = starts[0]["slot_id"]
    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="RUNNING"))
    # reservation released once the slot is actually running
    assert db.node_dict(db.get_node("node-a"))["cpu_reserved"] == 0

    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="SUCCEEDED", exit_code=0))
    assert db.get_group(group_id)["status"] == "SUCCEEDED"
    assert db.get_experiment(exp_id)["status"] == "COMPLETED"


def test_running_event_releases_lease_and_refreshes_capacity(
    service: ClusterService, db: Database, clock: FakeClock
) -> None:
    """RUNNING carries live resources: release + refresh must be atomic."""
    service.register(node_register())
    _, _group_id = create_experiment(db, clock)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    service.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]

    before = db.node_dict(db.get_node("node-a"))
    assert before["cpu_reserved"] == 1

    service.slot_event(
        "node-a",
        SlotEvent(
            slot_id=slot_id,
            state="RUNNING",
            cpu_free=27,
            mem_free_mb=111000,
            disk_free_gb=390,
        ),
    )

    node = db.node_dict(db.get_node("node-a"))
    assert node["cpu_reserved"] == 0
    assert node["mem_reserved_mb"] == 0
    assert node["cpu_free"] == 27
    assert node["mem_free_mb"] == 111000
    assert node["disk_free_gb"] == 390
    assert db.get_slot(slot_id)["status"] == "RUNNING"

    # A duplicate RUNNING must not release the reservation twice.
    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="RUNNING", cpu_free=27))
    node = db.node_dict(db.get_node("node-a"))
    assert node["cpu_reserved"] == 0
    assert node["mem_reserved_mb"] == 0


def test_metrics_extracted_from_result_archive(
    service: ClusterService, db: Database, store, clock: FakeClock
) -> None:
    service.register(node_register())
    _exp_id, group_id = create_experiment(db, clock)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    service.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]

    make_tar_zst(
        store,
        f"results/{slot_id}/result_{slot_id}.tar.zst",
        {"metrics.json": '{"tag": "done", "sleep_sec": 1, "rank": 0, "ok": true, "duration_sec": 1.5}'},
    )
    service.slot_event(
        "node-a",
        SlotEvent(
            slot_id=slot_id,
            state="SUCCEEDED",
            exit_code=0,
            result_path=f"results/{slot_id}/result_{slot_id}.tar.zst",
            log_path=f"logs/{slot_id}/stdout.log",
        ),
    )
    group = db.get_group(group_id)
    import json

    metrics = json.loads(group["metrics_json"])
    assert metrics["slots"]["0"]["tag"] == "done"
    assert metrics["ok"] is True
    assert metrics["duration_sec"] == 1.5


def test_scheduler_prefers_idle_nodes(service: ClusterService, db: Database, clock: FakeClock) -> None:
    for name, cores in (("node-a", 32), ("node-b", 32), ("node-c", 20)):
        service.register(node_register(name, cpu_total=cores, fabrics={"tailscale": "198.51.100.51"}))
    ids = [create_experiment(db, clock, name=f"g{i}")[1] for i in range(3)]

    service.tick()

    placed = set()
    for group_id in ids:
        slots = db.slots_for_group(group_id)
        assert len(slots) == 1
        placed.add(slots[0]["node_id"])
    assert len(placed) == 3, f"tasks were not spread across nodes: {placed}"


def test_small_node_still_receives_work(service: ClusterService, db: Database, clock: FakeClock) -> None:
    """A 16 GiB desktop with an 8 GiB reservation must not be starved by big hosts."""
    service.register(node_register("big", cpu_total=32, mem_total_mb=128000))
    service.register(
        node_register("small", cpu_total=20, mem_total_mb=16000, reserve_mem_mb=8192, reserve_cpu=4)
    )
    ids = [create_experiment(db, clock, name=f"s{i}")[1] for i in range(6)]

    service.tick()

    placed = [db.slots_for_group(g)[0]["node_id"] for g in ids]
    assert "small" in placed, f"small node starved: {placed}"
    assert placed.count("small") >= 3, placed


def test_memory_headroom_filter(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register("small-mem", mem_total_mb=1024))
    _, group_id = create_experiment(db, clock, name="mem", mem_mb=4096)
    service.tick()
    assert db.get_group(group_id)["status"] == "PENDING"


def test_disk_floor_filter(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register("low-disk", disk_free_gb=10, disk_floor_gb=50))
    _, group_id = create_experiment(db, clock, name="disk", mem_mb=256)
    service.tick()
    assert db.get_group(group_id)["status"] == "PENDING"


def test_gang_requires_stable_tier_and_shared_fabric(
    service: ClusterService, db: Database, clock: FakeClock
) -> None:
    service.register(node_register("ephemeral-1", tier="ephemeral"))
    service.register(node_register("no-fabric", fabrics={"tailscale": "198.51.100.59"}))
    service.register(node_register("stable-1", fabrics={"rack-lan": "198.51.100.1"}))
    _, group_id = create_experiment(db, clock, name="gang", gang_size=2, fabric="rack-lan")

    service.tick()
    assert db.get_group(group_id)["status"] == "PENDING"

    service.register(node_register("stable-2", fabrics={"rack-lan": "198.51.100.2"}))
    service.tick()
    assert db.get_group(group_id)["status"] == "LEASING"
    reserves = commands_of(db, "RESERVE_LEASE")
    assert {r["fabric_ip"] for r in reserves} == {"198.51.100.1", "198.51.100.2"}


def test_gang_generic_over_k(service: ClusterService, db: Database, clock: FakeClock) -> None:
    for i in range(3):
        service.register(node_register(f"n{i}", fabrics={"rack-lan": f"198.51.100.{i + 1}"}))
    _, group_id = create_experiment(db, clock, name="k3", gang_size=3, fabric="rack-lan")
    service.tick()
    assert db.get_group(group_id)["status"] == "LEASING"
    assert len(commands_of(db, "RESERVE_LEASE")) == 3


def test_heartbeat_timeout_requeues_running_group(
    service: ClusterService, db: Database, clock: FakeClock
) -> None:
    service.register(node_register())
    _, group_id = create_experiment(db, clock)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    service.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]
    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="RUNNING"))

    db.execute("DELETE FROM worker_commands")  # clear queue so we only see recovery output
    clock.advance(30)
    service.tick()

    assert db.node_dict(db.get_node("node-a"))["status"] == "OFFLINE"
    group = db.get_group(group_id)
    assert group["status"] == "PENDING"
    assert group["retry_count"] == 1
    assert [c["slot_id"] for c in commands_of(db, "ABORT_SLOT")] == [slot_id]

    # node comes back and the task is rescheduled
    service.register(node_register())
    service.tick()
    assert db.get_group(group_id)["status"] == "LEASING"


def test_retry_exhaustion_fails_group(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register())
    exp_id, group_id = create_experiment(db, clock, max_retries=0)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    service.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]
    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="RUNNING"))

    clock.advance(30)
    service.tick()
    assert db.get_group(group_id)["status"] == "FAILED"
    assert db.get_experiment(exp_id)["status"] == "FAILED"


def test_cancel_aborts_running_slot(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register())
    exp_id, group_id = create_experiment(db, clock)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    service.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]
    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="RUNNING"))

    db.execute("DELETE FROM worker_commands")
    cancelled = service.cancel_experiment(exp_id)
    assert cancelled == 1
    assert db.get_group(group_id)["status"] == "CANCELLED"
    assert db.get_slot(slot_id)["status"] == "ABORTED"
    assert [c["slot_id"] for c in commands_of(db, "ABORT_SLOT")] == [slot_id]


def test_application_failure_does_not_retry(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register())
    _exp_id, group_id = create_experiment(db, clock)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    service.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]
    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="FAILED", exit_code=3))

    group = db.get_group(group_id)
    assert group["status"] == "FAILED"
    assert group["retry_count"] == 0
    assert db.get_experiment(_exp_id)["status"] == "FAILED"


def test_lease_refusal_requeues_group(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register())
    _, group_id = create_experiment(db, clock)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    ack = service.lease_ack(
        "node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=False, reason="paused")
    )
    assert ack.accepted is False
    group = db.get_group(group_id)
    assert group["status"] == "PENDING"
    assert group["retry_count"] == 1
    assert db.node_dict(db.get_node("node-a"))["cpu_reserved"] == 0


def test_paused_node_not_scheduled(service: ClusterService, db: Database, clock: FakeClock) -> None:
    service.register(node_register())
    service.set_node_state("node-a", "PAUSED")
    service.heartbeat(
        HeartbeatRequest(node_id="node-a", status="PAUSED", cpu_free=32, mem_free_mb=128000, disk_free_gb=400)
    )
    _, group_id = create_experiment(db, clock)
    service.tick()
    assert db.get_group(group_id)["status"] == "PENDING"
    assert db.query_one("SELECT payload_json FROM worker_commands WHERE kind='SET_STATE'") is not None


def test_cancel_during_build_releases_reservation(
    service: ClusterService, db: Database, clock: FakeClock
) -> None:
    """BUILDING holds the lease; aborting it must give the capacity back."""
    service.register(node_register())
    exp_id, group_id = create_experiment(db, clock)
    service.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    service.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]

    service.slot_event("node-a", SlotEvent(slot_id=slot_id, state="BUILDING"))
    assert db.get_slot(slot_id)["status"] == "BUILDING"
    assert db.node_dict(db.get_node("node-a"))["cpu_reserved"] == 1

    service.cancel_experiment(exp_id)
    node = db.node_dict(db.get_node("node-a"))
    assert node["cpu_reserved"] == 0
    assert node["mem_reserved_mb"] == 0
    assert db.get_group(group_id)["status"] == "CANCELLED"


def test_startup_reconcile_clears_phantom_reservations(db: Database, clock) -> None:
    db.upsert_node(node_register(), clock())
    db.adjust_reservation("node-a", 6, 4096)
    assert db.node_dict(db.get_node("node-a"))["cpu_reserved"] == 6

    db.reconcile_reservations()
    node = db.node_dict(db.get_node("node-a"))
    assert node["cpu_reserved"] == 0
    assert node["mem_reserved_mb"] == 0


def test_startup_grace_does_not_reap_nodes_before_first_heartbeat(
    db: Database, store: ObjectStore, settings: Settings, clock: FakeClock
) -> None:
    """A CP restart must not read pre-restart heartbeats as a node outage."""
    first = ClusterService(db, store, settings, clock)
    first.register(node_register())
    _, group_id = create_experiment(db, clock)
    first.tick()
    reserve = commands_of(db, "RESERVE_LEASE")[0]
    first.lease_ack("node-a", LeaseAck(lease_id=reserve["lease_id"], accepted=True))
    slot_id = commands_of(db, "START_SLOT")[0]["slot_id"]
    first.slot_event("node-a", SlotEvent(slot_id=slot_id, state="RUNNING"))

    # restart the service later than the heartbeat timeout: the freshly booted
    # process must first give workers a chance to heartbeat again
    clock.advance(settings.heartbeat_timeout + 5)
    restarted = ClusterService(db, store, settings, clock)
    restarted.tick()
    assert db.node_dict(db.get_node("node-a"))["status"] == "ONLINE"
    assert db.get_group(group_id)["status"] == "RUNNING"
    assert commands_of(db, "ABORT_SLOT") == []

    # a node that stays silent past the grace window is still reaped
    clock.advance(settings.heartbeat_timeout + 1)
    restarted.tick()
    assert db.node_dict(db.get_node("node-a"))["status"] == "OFFLINE"
    assert db.get_group(group_id)["status"] == "PENDING"
