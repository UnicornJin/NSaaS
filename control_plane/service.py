"""Cluster orchestration: scheduling loop, lease state machine, fault recovery.

The service is deliberately synchronous (SQLite + local object store); the API
layer wraps it in ``async`` handlers and the scheduler loop just calls
``tick()`` on a timer. This keeps lease reservation trivially serializable and
makes the state machine directly unit-testable.
"""

from __future__ import annotations

import asyncio
import logging
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar

from adapters.registry import get_adapter

from control_plane.config import Settings
from control_plane.db import Database, _json, _unjson, new_id
from control_plane.models import (
    ClusterManifestEntry,
    Command,
    HeartbeatRequest,
    HeartbeatResponse,
    LeaseAck,
    NodeRegister,
    SlotContext,
    SlotEvent,
    SnapshotMeta,
)
from control_plane.store import ObjectStore

logger = logging.getLogger("nsaas.service")

TERMINAL_GROUP = {"SUCCEEDED", "FAILED", "CACHED", "CANCELLED"}
TERMINAL_SLOT = {"SUCCEEDED", "FAILED", "ABORTED"}
MEM_HEADROOM = 1.15


class UnknownNode(LookupError):
    pass


class ClusterService:
    def __init__(
        self,
        db: Database,
        store: ObjectStore,
        settings: Settings,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.db = db
        self.store = store
        self.settings = settings
        self.clock = clock

    # =====================================================================
    # scheduling loop
    # =====================================================================
    async def run_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                self.tick()
            except Exception:  # never let the scheduler die
                logger.exception("scheduler tick failed")
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.settings.scheduler_interval)
            except TimeoutError:
                continue

    def tick(self) -> None:
        now = self.clock()
        self._expire_leases(now)
        self._reap_offline(now)
        self._schedule_pending(now)
        self._commit_ready_groups(now)

    # =====================================================================
    # node lifecycle
    # =====================================================================
    def register(self, reg: NodeRegister) -> None:
        now = self.clock()
        self.db.upsert_node(reg, now)
        logger.info("node registered: %s tier=%s fabrics=%s", reg.node_id, reg.tier, reg.fabrics)

    def heartbeat(self, req: HeartbeatRequest) -> HeartbeatResponse:
        now = self.clock()
        if not self.db.touch_heartbeat(
            req.node_id,
            req.status,
            req.cpu_free,
            req.mem_free_mb,
            req.disk_free_gb,
            req.agent_version,
            now,
        ):
            raise UnknownNode(req.node_id)
        commands = [Command(**c) for c in self.db.claim_commands(req.node_id, 16, now)]
        return HeartbeatResponse(server_time=now, commands=commands)

    def claim_commands(self, node_id: str, limit: int = 16) -> list[Command]:
        return [Command(**c) for c in self.db.claim_commands(node_id, limit, self.clock())]

    def set_node_state(self, node_id: str, state: str) -> None:
        if self.db.get_node(node_id) is None:
            raise UnknownNode(node_id)
        now = self.clock()
        self.db.set_node_status(node_id, state)
        self.db.enqueue_command(node_id, "SET_STATE", {"state": state}, now)
        logger.info("node %s -> %s", node_id, state)

    def _reap_offline(self, now: float) -> None:
        cutoff = now - self.settings.heartbeat_timeout
        for node_id in self.db.stale_nodes(cutoff):
            self.db.set_node_status(node_id, "OFFLINE")
            self.db.execute(
                "UPDATE nodes SET cpu_reserved=0, mem_reserved_mb=0 WHERE node_id=?", (node_id,)
            )
            logger.warning("node %s missed heartbeats -> OFFLINE", node_id)
            rows = self.db.query(
                """SELECT DISTINCT group_id FROM task_slots
                   WHERE node_id=? AND status IN ('PENDING','RESERVED','BUILDING','RUNNING')""",
                (node_id,),
            )
            for row in rows:
                self._handle_node_loss(row["group_id"], now)

    def _handle_node_loss(self, group_id: str, now: float) -> None:
        group = self.db.get_group(group_id)
        if group is None or group["status"] in TERMINAL_GROUP:
            return
        logger.warning("linked fate: group %s lost a node, requeueing", group_id)
        self._requeue_group(group, now, reason="node_offline", abort_running=True)

    # =====================================================================
    # lease state machine
    # =====================================================================
    def lease_ack(self, node_id: str, ack: LeaseAck) -> LeaseAck:
        now = self.clock()
        slot = self.db.slot_by_lease(ack.lease_id)
        if slot is None:
            return LeaseAck(lease_id=ack.lease_id, accepted=False, reason="unknown lease")
        if slot["node_id"] != node_id:
            return LeaseAck(lease_id=ack.lease_id, accepted=False, reason="lease owned by another node")
        group = self.db.get_group(slot["group_id"])
        if group is None or group["status"] not in {"LEASING", "PENDING"}:
            return LeaseAck(lease_id=ack.lease_id, accepted=False, reason="lease no longer valid")

        if not ack.accepted:
            logger.warning("lease %s refused by %s: %s", ack.lease_id, node_id, ack.reason)
            self._requeue_group(group, now, reason=f"lease_refused:{ack.reason}", abort_running=False)
            return LeaseAck(lease_id=ack.lease_id, accepted=False, reason="group requeued")

        self.db.update_slot(
            slot["slot_id"],
            status="RESERVED",
            allocated_ports=_json(ack.ports),
            fabric_ip=ack.fabric_ip or slot["fabric_ip"],
        )
        slots = self.db.slots_for_group(group["group_id"])
        if slots and all(s["status"] == "RESERVED" for s in slots):
            self._start_group(group, slots, now)
        return LeaseAck(lease_id=ack.lease_id, accepted=True, ports=ack.ports)

    def slot_event(self, node_id: str, event: SlotEvent) -> None:
        now = self.clock()
        slot = self.db.get_slot(event.slot_id)
        if slot is None:
            logger.warning("event for unknown slot %s", event.slot_id)
            return
        group = self.db.get_group(slot["group_id"])
        if group is None:
            return
        if group["status"] in TERMINAL_GROUP:
            # Late event for a cancelled/failed group: make sure the worker
            # is told to stop if it is somehow still running.
            if event.state in {"RUNNING", "BUILDING"}:
                self.db.enqueue_command(
                    node_id, "ABORT_SLOT", {"slot_id": slot["slot_id"], "lease_id": slot["lease_id"]}, now
                )
            return

        if event.state in {"BUILDING", "RUNNING"}:
            self._mark_slot_progress(slot, event, group, now)
            return

        if event.state in {"SUCCEEDED", "FAILED", "ABORTED"}:
            self._release_holding(slot)
            self.db.update_slot(
                slot["slot_id"],
                status=event.state,
                exit_code=event.exit_code,
                result_path=event.result_path or slot["result_path"],
                log_path=event.log_path or slot["log_path"],
                finished_at=now,
            )
            self._merge_metrics(group, slot["slot_id"], event)
            if event.state == "SUCCEEDED":
                self._maybe_complete_group(group["group_id"], now)
            else:
                self._abort_group(group, now, status="FAILED", reason=event.message)
            return

    def _mark_slot_progress(self, slot: Any, event: SlotEvent, group: Any, now: float) -> None:
        """BUILDING/RUNNING transition.

        The RUNNING report carries the worker's freshly sampled capacity, so the
        reservation release and the node capacity refresh happen in *one*
        transaction — no window where the node looks both leased and free.
        """
        holding = slot["status"] in self.HOLDING_SLOT_STATES
        with self.db.tx() as conn:
            if event.state == "RUNNING":
                conn.execute(
                    "UPDATE task_slots SET status='RUNNING', started_at=COALESCE(started_at, ?) WHERE slot_id=?",
                    (now, slot["slot_id"]),
                )
            else:
                conn.execute(
                    "UPDATE task_slots SET status='BUILDING' WHERE slot_id=?", (slot["slot_id"],)
                )
            if holding and event.state == "RUNNING" and slot["node_id"]:
                conn.execute(
                    """UPDATE nodes SET cpu_reserved=MAX(0, cpu_reserved-?),
                                       mem_reserved_mb=MAX(0, mem_reserved_mb-?)
                       WHERE node_id=?""",
                    (int(slot["cores"]), int(slot["mem_mb"]), slot["node_id"]),
                )
            if event.state == "RUNNING" and slot["node_id"] and event.cpu_free is not None:
                conn.execute(
                    """UPDATE nodes SET cpu_free=COALESCE(?, cpu_free),
                                       mem_free_mb=COALESCE(?, mem_free_mb),
                                       disk_free_gb=COALESCE(?, disk_free_gb)
                       WHERE node_id=?""",
                    (event.cpu_free, event.mem_free_mb, event.disk_free_gb, slot["node_id"]),
                )
            if group["status"] == "LEASING" and event.state == "RUNNING":
                conn.execute(
                    "UPDATE task_groups SET status='RUNNING', started_at=?, lease_deadline=NULL WHERE group_id=?",
                    (now, group["group_id"]),
                )

    def _merge_metrics(self, group: Any, slot_id: str, event: SlotEvent) -> None:
        slot = self.db.get_slot(slot_id)
        if slot is None:
            return
        experiment = self.db.get_experiment(group["exp_id"])
        adapter = get_adapter(experiment["sim_type"])
        metrics: dict[str, Any] | None = None
        if slot["result_path"]:
            try:
                with tempfile.TemporaryDirectory(prefix="nsaas-metrics-") as tmp:
                    self.store.extract_tar_zst(slot["result_path"], Path(tmp))
                    metrics = adapter.parse_metrics(Path(tmp), int(event.exit_code or 0))
            except Exception:  # missing/corrupt archive must not kill the scheduler
                logger.exception("failed to extract metrics for slot %s", slot_id)
        if metrics is None:
            if event.exit_code is None:
                return
            metrics = {"exit_code": event.exit_code, "ok": event.exit_code == 0}

        current = _unjson(group["metrics_json"], {}) or {}
        slots_metrics: dict[str, Any] = current.get("slots", {})
        slots_metrics[str(slot["rank"])] = metrics
        summary: dict[str, Any] = {
            "slots": slots_metrics,
            "ok": all(bool(m.get("ok")) for m in slots_metrics.values()) if slots_metrics else None,
        }
        durations = [m.get("duration_sec") for m in slots_metrics.values() if isinstance(m.get("duration_sec"), (int, float))]
        if durations:
            summary["duration_sec"] = round(max(durations), 3)
        if len(slots_metrics) == 1:
            summary["duration_sec"] = slots_metrics["0"].get("duration_sec", summary.get("duration_sec"))
        self.db.update_group(group["group_id"], metrics_json=_json(summary))

    def _maybe_complete_group(self, group_id: str, now: float) -> None:
        group = self.db.get_group(group_id)
        if group is None or group["status"] in TERMINAL_GROUP:
            return
        slots = self.db.slots_for_group(group_id)
        if slots and all(s["status"] == "SUCCEEDED" for s in slots):
            self.db.update_group(group_id, status="SUCCEEDED", finished_at=now)
            self.db.finish_experiment_if_done(group["exp_id"], now)

    def _expire_leases(self, now: float) -> None:
        for group in self.db.leasing_groups():
            deadline = group["lease_deadline"]
            if deadline is None or deadline > now:
                continue
            logger.warning("lease for group %s expired", group["group_id"])
            self._requeue_group(group, now, reason="lease_timeout", abort_running=False)

    def _commit_ready_groups(self, now: float) -> None:
        for group in self.db.leasing_groups():
            if group["lease_deadline"] is not None and group["lease_deadline"] < now:
                continue
            slots = self.db.slots_for_group(group["group_id"])
            if slots and all(s["status"] == "RESERVED" for s in slots):
                self._start_group(group, slots, now)

    # =====================================================================
    # scheduling
    # =====================================================================
    def _schedule_pending(self, now: float) -> None:
        for group in self.db.pending_groups(limit=64):
            experiment = self.db.get_experiment(group["exp_id"])
            if experiment is None:
                continue
            chosen = self._pick_nodes(group, experiment["sim_type"])
            if len(chosen) < int(group["gang_size"]):
                continue
            self._reserve_group(group, experiment, chosen, now)

    def _pick_nodes(self, group: Any, sim_type: str) -> list[Any]:
        """Return up to ``gang_size`` eligible nodes.

        Ordering is "fewest active slots first, then most headroom", so a
        small-but-idle machine still receives work instead of every task
        piling onto the biggest host. Generic over any K >= 1: the caller
        compares ``len(result)`` against ``group.gang_size`` and skips the
        group when the cluster cannot satisfy the whole gang atomically.
        """
        gang_size = int(group["gang_size"])
        fabric = group["required_fabric"]
        need_cpu = int(group["cores_per_slot"])
        need_mem = int(group["mem_mb_per_slot"]) * MEM_HEADROOM
        required_os = group["required_os"] or "linux"
        active = self.db.active_slot_counts()

        scored: list[tuple[int, float, str, Any]] = []
        for row in self.db.list_nodes():
            node = self.db.node_dict(row)
            if node["status"] != "ONLINE":
                continue
            if node["os"] != required_os:
                continue
            if sim_type not in node["simulators"]:
                continue
            if node["disk_free_gb"] < node["disk_floor_gb"]:
                continue
            avail_cpu = node["cpu_free"] - node["cpu_reserved"]
            avail_mem = node["mem_free_mb"] - node["mem_reserved_mb"]
            if avail_cpu < need_cpu or avail_mem < need_mem:
                continue
            if gang_size > 1:
                if node["tier"] != "stable":
                    continue
                if not fabric or fabric not in node["fabrics"]:
                    continue
            cpu_total = max(1, node["cpu_total"])
            mem_total = max(1, node["mem_total_mb"])
            headroom = min(
                (avail_cpu - need_cpu) / cpu_total,
                (avail_mem - need_mem) / mem_total,
            )
            scored.append((active.get(node["node_id"], 0), headroom, node["node_id"], row))

        scored.sort(key=lambda item: (item[0], -item[1], item[2]))
        return [row for _, _, _, row in scored[:gang_size]]

    def _reserve_group(self, group: Any, experiment: Any, nodes: list[Any], now: float) -> None:
        group_id = group["group_id"]
        fabric = group["required_fabric"]
        deadline = now + self.settings.lease_ttl
        self.db.update_group(group_id, status="LEASING", lease_deadline=deadline)

        for rank, row in enumerate(nodes):
            node = self.db.node_dict(row)
            slot_id = new_id("slot")
            lease_id = new_id("lease")
            fabric_ip = ""
            if fabric:
                fabric_ip = node["fabrics"].get(fabric, "")
            if not fabric_ip:
                fabric_ip = node["fabrics"].get("tailscale") or next(iter(node["fabrics"].values()), "127.0.0.1")

            self.db.create_slot(
                slot_id=slot_id,
                group_id=group_id,
                rank=rank,
                node_id=node["node_id"],
                lease_id=lease_id,
                cores=int(group["cores_per_slot"]),
                mem_mb=int(group["mem_mb_per_slot"]),
            )
            self.db.adjust_reservation(
                node["node_id"], int(group["cores_per_slot"]), int(group["mem_mb_per_slot"])
            )
            params = _unjson(group["params_json"], {})
            self.db.enqueue_command(
                node["node_id"],
                "RESERVE_LEASE",
                {
                    "lease_id": lease_id,
                    "slot_id": slot_id,
                    "group_id": group_id,
                    "exp_id": group["exp_id"],
                    "rank": rank,
                    "gang_size": int(group["gang_size"]),
                    "cores": int(group["cores_per_slot"]),
                    "mem_mb": int(group["mem_mb_per_slot"]),
                    "ports_needed": int(params.get("ports", 0) or 0),
                    "fabric": fabric,
                    "fabric_ip": fabric_ip,
                    "tier": node["tier"],
                },
                now,
            )
        logger.info(
            "group %s LEASING on %s",
            group_id,
            [self.db.node_dict(n)["node_id"] for n in nodes],
        )

    def _start_group(self, group: Any, slots: list[Any], now: float) -> None:
        group_id = group["group_id"]
        experiment = self.db.get_experiment(group["exp_id"])
        adapter = get_adapter(experiment["sim_type"])
        params = _unjson(group["params_json"], {})

        manifest = [
            ClusterManifestEntry(
                rank=int(s["rank"]),
                node_id=str(s["node_id"]),
                ip=str(s["fabric_ip"] or "127.0.0.1"),
                ports=_unjson(s["allocated_ports"], []),
            )
            for s in slots
        ]
        snapshot = SnapshotMeta(
            tree_hash=experiment["tree_hash"],
            repo_id=experiment["sim_type"],
            sim_type=experiment["sim_type"],
            stream_key=experiment["stream_key"],
            origin_host="control-plane",
            origin_path="/",
        )
        build_plan = adapter.make_build_plan(snapshot, experiment["build_profile"], int(group["cores_per_slot"]))
        snapshot_path = ""
        if build_plan.compile_cmd and experiment["tree_hash"] != "0" * 64:
            snapshot_path = f"snapshots/{experiment['tree_hash']}.tar.zst"

        for slot in slots:
            node_row = self.db.get_node(slot["node_id"])
            node = self.db.node_dict(node_row) if node_row is not None else {"nice_level": 0}
            ctx = SlotContext(
                slot_id=slot["slot_id"],
                rank=int(slot["rank"]),
                gang_size=int(group["gang_size"]),
                node_id=str(slot["node_id"]),
                fabric_ip=str(slot["fabric_ip"] or "127.0.0.1"),
                ports=_unjson(slot["allocated_ports"], []),
                seed=int(group["seed"]),
                cluster_manifest=manifest,
            )
            run_plan = adapter.materialize_slot(params, int(group["seed"]), ctx)
            run_plan.nice_level = max(int(run_plan.nice_level), int(node["nice_level"]))
            self.db.enqueue_command(
                slot["node_id"],
                "START_SLOT",
                {
                    "slot_id": slot["slot_id"],
                    "lease_id": slot["lease_id"],
                    "group_id": group_id,
                    "snapshot_path": snapshot_path,
                    "run_plan": run_plan.model_dump(),
                    "build_plan": build_plan.model_dump(),
                },
                now,
            )
        self.db.update_group(group_id, status="RUNNING", started_at=now, lease_deadline=None)
        logger.info("group %s RUNNING on %s", group_id, [s["node_id"] for s in slots])

    # =====================================================================
    # failure / cancellation
    # =====================================================================
    HOLDING_SLOT_STATES: ClassVar[frozenset[str]] = frozenset({"PENDING", "RESERVED", "BUILDING"})

    def _release_holding(self, slot: Any) -> None:
        """Free the reservation a slot holds (idempotent via slot status).

        BUILDING holds the reservation too: the node is busy compiling, so the
        lease must survive until the slot RUNs or is released.
        """
        if slot["status"] in self.HOLDING_SLOT_STATES and slot["node_id"]:
            self.db.adjust_reservation(slot["node_id"], -int(slot["cores"]), -int(slot["mem_mb"]))

    def _abort_group(self, group: Any, now: float, status: str, reason: str | None = None) -> None:
        group_id = group["group_id"]
        slots = self.db.slots_for_group(group_id)
        for slot in slots:
            if slot["status"] in {"RESERVED", "RUNNING", "BUILDING"} and slot["lease_id"]:
                self.db.enqueue_command(
                    slot["node_id"],
                    "ABORT_SLOT",
                    {"slot_id": slot["slot_id"], "lease_id": slot["lease_id"], "reason": reason},
                    now,
                )
            self._release_holding(slot)
            if slot["status"] not in TERMINAL_SLOT:
                self.db.update_slot(slot["slot_id"], status="ABORTED", finished_at=now)
        self.db.update_group(group_id, status=status, finished_at=now)
        self.db.finish_experiment_if_done(group["exp_id"], now)
        logger.warning("group %s -> %s (%s)", group_id, status, reason or "no reason")

    def _requeue_group(
        self, group: Any, now: float, reason: str, abort_running: bool
    ) -> None:
        group_id = group["group_id"]
        slots = self.db.slots_for_group(group_id)
        for slot in slots:
            if slot["status"] == "RUNNING" and abort_running and slot["lease_id"]:
                self.db.enqueue_command(
                    slot["node_id"],
                    "ABORT_SLOT",
                    {"slot_id": slot["slot_id"], "lease_id": slot["lease_id"], "reason": reason},
                    now,
                )
            if slot["status"] in self.HOLDING_SLOT_STATES and slot["lease_id"]:
                self.db.enqueue_command(
                    slot["node_id"], "RELEASE_LEASE", {"lease_id": slot["lease_id"]}, now
                )
            self._release_holding(slot)

        retry = int(group["retry_count"]) + 1
        self.db.delete_slots_for_group(group_id)
        if retry > int(group["max_retries"]):
            self.db.update_group(
                group_id, status="FAILED", retry_count=retry, finished_at=now, lease_deadline=None
            )
            self.db.finish_experiment_if_done(group["exp_id"], now)
            logger.error("group %s exhausted retries (%s)", group_id, reason)
        else:
            self.db.update_group(
                group_id,
                status="PENDING",
                retry_count=retry,
                started_at=None,
                lease_deadline=None,
            )
            logger.warning("group %s requeued (%s), retry %d", group_id, reason, retry)

    # =====================================================================
    # submission (with run_hash cache)
    # =====================================================================
    def submit_experiment(
        self,
        *,
        spec: Any,
        raw_yaml: str,
        tree_hash: str,
        stream_key: str,
        build_profile: str,
        name: str,
        created_by_host: str,
        no_cache: bool = False,
        max_retries: int = 2,
    ) -> tuple[str, int, int]:
        """Create an experiment, expand its matrix and apply the run_hash cache.

        Returns ``(exp_id, group_count, cached_count)``.
        """
        from control_plane.spec import compute_run_hash, expand_params, validate_params

        combos = expand_params(spec)
        if not combos:
            raise ValueError("experiment expands to zero tasks")
        for params in combos:
            validate_params(spec.sim_type, params)

        adapter = get_adapter(spec.sim_type)
        now = self.clock()
        exp_id = new_id("exp")
        self.db.create_experiment(
            exp_id=exp_id,
            name=name,
            sim_type=spec.sim_type,
            tree_hash=tree_hash,
            stream_key=stream_key,
            build_profile=build_profile,
            spec_yaml=raw_yaml,
            created_by_host=created_by_host,
            now=now,
        )

        cached = 0
        for params in combos:
            resources = adapter.plan_resources(params)
            run_hash = compute_run_hash(spec.sim_type, tree_hash, build_profile, params, spec.seed)
            source = None
            if not no_cache:
                source = self.db.query_one(
                    """SELECT group_id FROM task_groups
                       WHERE run_hash=? AND status='SUCCEEDED'
                       ORDER BY finished_at DESC LIMIT 1""",
                    (run_hash,),
                )
            self.db.create_group(
                group_id=new_id("grp"),
                exp_id=exp_id,
                run_hash=run_hash,
                params=params,
                seed=spec.seed,
                gang_size=resources.gang_size,
                cores_per_slot=resources.cores_per_slot,
                mem_mb_per_slot=resources.mem_mb_per_slot,
                required_fabric=resources.required_fabric,
                required_os=resources.required_os,
                now=now,
                max_retries=max_retries,
                status="CACHED" if source is not None else "PENDING",
                cached_from_id=str(source["group_id"]) if source is not None else None,
            )
            if source is not None:
                cached += 1

        if cached == len(combos):
            self.db.finish_experiment_if_done(exp_id, now)
        logger.info(
            "experiment %s submitted: %d groups (%d cached by run_hash)", exp_id, len(combos), cached
        )
        return exp_id, len(combos), cached

    def cancel_experiment(self, exp_id: str) -> int:
        now = self.clock()
        experiment = self.db.get_experiment(exp_id)
        if experiment is None:
            raise KeyError(exp_id)
        cancelled = 0
        for group in self.db.groups_for_experiment(exp_id):
            if group["status"] in TERMINAL_GROUP:
                continue
            self._abort_group(group, now, status="CANCELLED", reason="user cancelled")
            cancelled += 1
        self.db.execute(
            "UPDATE experiments SET status='CANCELLED', finished_at=? WHERE exp_id=? AND status!='COMPLETED'",
            (now, exp_id),
        )
        return cancelled
