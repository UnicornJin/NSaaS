"""Milestone 3: builder_distribute single-flight, gang filtering, fabric hold,
atomic K-node leases and linked-fate abort."""

from __future__ import annotations

import json

from control_plane.db import Database
from control_plane.models import BuildEvent, LeaseAck, SlotEvent
from control_plane.service import ClusterService
from tests.conftest import (
    FakeClock,
    commands_of,
    create_experiment,
    create_snapshot,
    node_register,
)

TREE = "a" * 64
RACK = {"rack-lan": "198.51.100.1", "tailscale": "198.51.100.51"}
RACK2 = {"rack-lan": "198.51.100.2", "tailscale": "198.51.100.52"}


def days_params(**overrides: object) -> dict:
    params: dict = {
        "strategy": "builder_distribute",
        "binary": "gang_sim",
        "nodes": 2,
        "threads": 1,
        "mem_mb": 1024,
        "args": ["--mode", "normal"],
    }
    params.update(overrides)
    return params


def cmds(db: Database, kind: str) -> list[tuple[str, dict]]:
    rows = db.query(
        "SELECT * FROM worker_commands WHERE kind=? AND status='PENDING' ORDER BY created_at", (kind,)
    )
    return [(r["node_id"], json.loads(r["payload_json"])) for r in rows]


def setup_rack(service: ClusterService, db: Database, clock: FakeClock, cpu_total: int = 32) -> None:
    create_snapshot(db, TREE)
    service.register(
        node_register(
            "node-a", cpu_total=cpu_total, fabrics=RACK, simulators=["mock", "days"]
        )
    )
    service.register(
        node_register(
            "node-b", cpu_total=cpu_total, fabrics=RACK2, simulators=["mock", "days"]
        )
    )


def gang_group(db: Database, clock: FakeClock, name: str, **kwargs: object) -> tuple[str, str]:
    params = days_params(tag=name)
    params.update(kwargs.pop("params", {}))
    return create_experiment(
        db,
        clock,
        name=name,
        sim_type="days",
        gang_size=2,
        fabric="rack-lan",
        tree_hash=TREE,
        params=params,
        **kwargs,  # type: ignore[arg-type]
    )


def drive_to_running(service: ClusterService, db: Database, clock: FakeClock, group_id: str) -> str:
    """Single-flight build -> READY -> lease -> ack -> both slots RUNNING."""
    service.tick()
    artifact = db.query_one("SELECT * FROM artifacts")
    if artifact is not None and artifact["status"] == "BUILDING":
        service.build_event(
            str(artifact["builder_node_id"]),
            BuildEvent(
                build_hash=artifact["build_hash"],
                state="BUILD_SUCCEEDED",
                object_path=f"artifacts/{artifact['build_hash']}.tar.zst",
            ),
        )
    service.tick()

    reserves = cmds(db, "RESERVE_LEASE")
    assert len(reserves) == 2, reserves
    for node_id, payload in reserves:
        service.lease_ack(
            node_id, LeaseAck(lease_id=payload["lease_id"], accepted=True, ports=[19000])
        )
    starts = cmds(db, "START_SLOT")
    assert len(starts) == 2, starts
    slot_ids = []
    for node_id, payload in starts:
        slot_ids.append(payload["slot_id"])
        service.slot_event(
            node_id, SlotEvent(slot_id=payload["slot_id"], state="RUNNING", cpu_free=8)
        )
    return slot_ids[0]


# ---------------------------------------------------------------------------
# builder_distribute
# ---------------------------------------------------------------------------
def test_single_flight_build_is_triggered_once(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    g1 = gang_group(db, clock, "g1")[1]
    g2 = gang_group(db, clock, "g2")[1]

    service.tick()
    builds = cmds(db, "RUN_BUILD")
    assert len(builds) == 1, builds
    artifact = db.query_one("SELECT * FROM artifacts")
    assert artifact is not None and artifact["status"] == "BUILDING"
    assert db.get_group(g1)["status"] == "PENDING"
    assert db.get_group(g2)["status"] == "PENDING"

    # Waiting groups must not trigger another build.
    service.tick()
    service.tick()
    assert len(cmds(db, "RUN_BUILD")) == 1

    builder = builds[0][0]
    assert builder in {"node-a", "node-b"}
    assert db.node_dict(db.get_node(builder))["cpu_reserved"] > 0


def test_build_success_unblocks_groups_with_artifact(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    group_id = gang_group(db, clock, "g1")[1]
    service.tick()
    build_hash = db.query_one("SELECT * FROM artifacts")["build_hash"]
    builder = db.query_one("SELECT * FROM artifacts")["builder_node_id"]

    service.build_event(
        builder,
        BuildEvent(
            build_hash=build_hash,
            state="BUILD_SUCCEEDED",
            object_path=f"artifacts/{build_hash}.tar.zst",
            log_path="builds/x.log",
        ),
    )
    assert db.get_artifact(build_hash)["status"] == "READY"
    assert db.node_dict(db.get_node(builder))["cpu_reserved"] == 0

    service.tick()
    assert db.get_group(group_id)["status"] == "LEASING"
    reserves = cmds(db, "RESERVE_LEASE")
    assert len(reserves) == 2
    assert {payload["fabric_ip"] for _, payload in reserves} == {"198.51.100.1", "198.51.100.2"}
    assert all(payload["ports_needed"] == 1 for _, payload in reserves)

    for node_id, payload in reserves:
        service.lease_ack(node_id, LeaseAck(lease_id=payload["lease_id"], accepted=True, ports=[19000]))
    starts = cmds(db, "START_SLOT")
    assert len(starts) == 2
    assert all(payload["artifact_object_path"] == f"artifacts/{build_hash}.tar.zst" for _, payload in starts)


def test_build_failure_fails_waiting_groups(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    exp_id, group_id = gang_group(db, clock, "g1")
    service.tick()
    artifact = db.query_one("SELECT * FROM artifacts")

    service.build_event(
        str(artifact["builder_node_id"]),
        BuildEvent(build_hash=artifact["build_hash"], state="BUILD_FAILED", message="cargo exploded"),
    )

    group = db.get_group(group_id)
    assert group["status"] == "FAILED"
    assert "cargo exploded" in (group["metrics_json"] or "")
    assert db.get_experiment(exp_id)["status"] == "FAILED"


def test_builder_offline_resets_artifact(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    gang_group(db, clock, "g1")
    service.tick()
    artifact = db.query_one("SELECT * FROM artifacts")
    builder = str(artifact["builder_node_id"])
    survivor = "node-b" if builder == "node-a" else "node-a"

    clock.advance(30)
    service.heartbeat(_hb(survivor, cpu_free=16, mem_free_mb=64000, disk_free_gb=400))
    service.tick()

    assert db.node_dict(db.get_node(builder))["status"] == "OFFLINE"
    current = db.query_one("SELECT * FROM artifacts")
    # Either a retry was already claimed on the surviving node, or the row is gone.
    if current is not None:
        assert current["builder_node_id"] == survivor
    assert db.node_dict(db.get_node(survivor))["status"] == "ONLINE"


# ---------------------------------------------------------------------------
# gang filtering & anti-starvation
# ---------------------------------------------------------------------------
def test_gang_excludes_overlay_only_and_ephemeral(service: ClusterService, db: Database, clock: FakeClock) -> None:
    create_snapshot(db, TREE)
    service.register(node_register("node-a", fabrics=RACK, simulators=["mock", "days"]))
    service.register(node_register("node-b", fabrics=RACK2, simulators=["mock", "days"]))
    service.register(
        node_register("node-c", fabrics={"tailscale": "198.51.100.53"}, simulators=["mock", "days"])
    )
    service.register(node_register("dev-seat", tier="ephemeral", fabrics=RACK, simulators=["mock", "days"]))

    gang_group(db, clock, "g1")[1]
    service.tick()
    builder = db.query_one("SELECT * FROM artifacts")["builder_node_id"]
    assert builder in {"node-a", "node-b"}

    service.build_event(
        str(builder),
        BuildEvent(build_hash=db.query_one("SELECT * FROM artifacts")["build_hash"], state="BUILD_SUCCEEDED", object_path="a.tar.zst"),
    )
    service.tick()
    nodes = {node_id for node_id, _ in cmds(db, "RESERVE_LEASE")}
    assert nodes == {"node-a", "node-b"}, nodes


def test_fabric_hold_steers_single_tasks_away(service: ClusterService, db: Database, clock: FakeClock) -> None:
    create_snapshot(db, TREE)
    service.register(node_register("node-a", cpu_total=2, fabrics=RACK, simulators=["mock", "days"]))
    service.register(node_register("node-b", cpu_total=2, fabrics=RACK2, simulators=["mock", "days"]))
    service.register(
        node_register("node-c", cpu_total=16, mem_total_mb=32000, fabrics={"tailscale": "198.51.100.53"})
    )

    # Simulate the two rack nodes being full: no allocatable CPU/memory.
    for node in ("node-a", "node-b"):
        service.heartbeat(
            _hb(node, cpu_free=0, mem_free_mb=0, disk_free_gb=400)
        )

    gang_group(db, clock, "g1")
    single = create_experiment(db, clock, name="s1", params={"tag": "s", "sleep_sec": 1, "fail": False, "mem_mb": 0})[1]

    service.tick()

    # The gang could not fit, but the fabric is physically large enough → hold.
    assert db.get_group(single)["status"] == "LEASING"
    slots = db.slots_for_group(single)
    assert [s["node_id"] for s in slots] == ["node-c"]


def test_partial_lease_rejection_rolls_back(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    group_id = gang_group(db, clock, "g1")[1]
    service.tick()
    build_hash = db.query_one("SELECT * FROM artifacts")["build_hash"]
    service.build_event(
        str(db.query_one("SELECT * FROM artifacts")["builder_node_id"]),
        BuildEvent(build_hash=build_hash, state="BUILD_SUCCEEDED", object_path="a.tar.zst"),
    )
    service.tick()
    reserves = cmds(db, "RESERVE_LEASE")
    assert len(reserves) == 2

    service.lease_ack(reserves[0][0], LeaseAck(lease_id=reserves[0][1]["lease_id"], accepted=True, ports=[1]))
    service.lease_ack(reserves[1][0], LeaseAck(lease_id=reserves[1][1]["lease_id"], accepted=False, reason="no ports"))

    group = db.get_group(group_id)
    assert group["status"] == "PENDING"
    assert group["retry_count"] == 1
    for node in ("node-a", "node-b"):
        assert db.node_dict(db.get_node(node))["cpu_reserved"] == 0


# ---------------------------------------------------------------------------
# linked fate
# ---------------------------------------------------------------------------
def test_application_failure_aborts_other_ranks(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    exp_id, group_id = gang_group(db, clock, "g1")
    drive_to_running(service, db, clock, group_id)

    slots = db.slots_for_group(group_id)
    assert len(slots) == 2
    victim = slots[0]
    service.slot_event(str(victim["node_id"]), SlotEvent(slot_id=victim["slot_id"], state="FAILED", exit_code=3))

    aborts = cmds(db, "ABORT_SLOT")
    assert len(aborts) == 1, aborts
    assert aborts[0][1]["slot_id"] == slots[1]["slot_id"]

    group = db.get_group(group_id)
    assert group["status"] == "FAILED"
    assert group["retry_count"] == 0
    assert db.get_experiment(exp_id)["status"] == "FAILED"


def test_node_loss_aborts_gang_and_retries(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    _exp_id, group_id = gang_group(db, clock, "g1")
    drive_to_running(service, db, clock, group_id)
    db.execute("DELETE FROM worker_commands")

    nodes = {s["node_id"] for s in db.slots_for_group(group_id)}
    survivor = next(iter(nodes - {sorted(nodes)[0]})) if len(nodes) == 2 else "node-b"

    clock.advance(30)
    service.heartbeat(_hb(survivor, cpu_free=16, mem_free_mb=64000, disk_free_gb=400))
    service.tick()

    group = db.get_group(group_id)
    assert group["status"] == "PENDING"
    assert group["retry_count"] == 1
    aborts = cmds(db, "ABORT_SLOT")
    assert len(aborts) == 1, aborts


def test_cancel_gang_aborts_every_rank(service: ClusterService, db: Database, clock: FakeClock) -> None:
    setup_rack(service, db, clock)
    exp_id, group_id = gang_group(db, clock, "g1")
    drive_to_running(service, db, clock, group_id)
    db.execute("DELETE FROM worker_commands")

    cancelled = service.cancel_experiment(exp_id)
    assert cancelled == 1
    aborts = cmds(db, "ABORT_SLOT")
    assert len(aborts) == 2
    assert db.get_group(group_id)["status"] == "CANCELLED"


def _hb(node: str, cpu_free: int, mem_free_mb: int, disk_free_gb: int):
    from control_plane.models import HeartbeatRequest

    return HeartbeatRequest(
        node_id=node,
        status="ONLINE",
        cpu_free=cpu_free,
        mem_free_mb=mem_free_mb,
        disk_free_gb=disk_free_gb,
    )


def test_metrics_merge_when_rank_one_finishes_first(
    service: ClusterService, db: Database, store, clock: FakeClock
) -> None:
    """Rank 1 reporting before rank 0 used to raise KeyError('0') and 500 the
    completion event, leaving the gang stuck."""
    from tests.conftest import make_tar_zst

    setup_rack(service, db, clock)
    _exp_id, group_id = gang_group(db, clock, "g1")
    drive_to_running(service, db, clock, group_id)
    slots = db.slots_for_group(group_id)
    rank_one = next(s for s in slots if s["rank"] == 1)
    rank_zero = next(s for s in slots if s["rank"] == 0)

    for slot, mbps in ((rank_one, 1400.0), (rank_zero, 900.0)):
        path = f"results/{slot['slot_id']}/result_{slot['slot_id']}.tar.zst"
        make_tar_zst(
            store,
            path,
            {"metrics.json": json.dumps({"rank": slot["rank"], "mbps": mbps, "ok": True})},
        )
        service.slot_event(
            str(slot["node_id"]),
            SlotEvent(slot_id=slot["slot_id"], state="SUCCEEDED", exit_code=0, result_path=path),
        )

    group = db.get_group(group_id)
    assert group["status"] == "SUCCEEDED"
    metrics = json.loads(group["metrics_json"])
    assert set(metrics["slots"]) == {"0", "1"}
    assert metrics["ok"] is True


def test_start_group_is_idempotent_under_racing_acks(
    service: ClusterService, db: Database, clock: FakeClock
) -> None:
    """K>=2 acks (and the scheduler tick) must start each rank exactly once."""
    for i in range(2):
        service.register(node_register(f"n{i}", fabrics={"rack-lan": f"198.51.100.{i + 1}"}))
    exp_id, group_id = create_experiment(db, clock, name="race", gang_size=2, fabric="rack-lan")
    service.tick()
    reserves = commands_of(db, "RESERVE_LEASE")
    assert len(reserves) == 2
    for reserve in reserves:
        node = db.slot_by_lease(reserve["lease_id"])["node_id"]
        service.lease_ack(node, LeaseAck(lease_id=reserve["lease_id"], accepted=True, ports=[1]))

    starts = commands_of(db, "START_SLOT")
    assert len(starts) == 2, "each rank starts exactly once"

    # A late duplicate (second ack handler or the commit pass) must be a no-op.
    group = db.get_group(group_id)
    slots = db.slots_for_group(group_id)
    service._start_group(group, slots, clock())
    assert len(commands_of(db, "START_SLOT")) == 2
    assert not db.update_group_if_status(group_id, "LEASING", status="RUNNING")
    assert db.get_experiment(exp_id)["status"] == "RUNNING"
