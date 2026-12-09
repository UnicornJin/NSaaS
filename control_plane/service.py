"""Cluster orchestration: scheduling loop, lease state machine, fault recovery.

The service is deliberately synchronous (SQLite + local object store); the API
layer wraps it in ``async`` handlers and the scheduler loop just calls
``tick()`` on a timer. This keeps lease reservation trivially serializable and
makes the state machine directly unit-testable.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import shlex
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar

from adapters.placeholders import join_cmd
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
DEFAULT_BUILD_CORES = 4
DEFAULT_BUILD_MEM_MB = 2048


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
        # Right after a restart the workers have not had a chance to heartbeat
        # yet; reaping immediately would mark every healthy node OFFLINE and
        # requeue all running experiments (observed during CP-only deploys).
        self._started_at = clock()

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
        if now - self._started_at < self.settings.heartbeat_timeout:
            return  # startup grace: let every worker heartbeat at least once
        cutoff = now - self.settings.heartbeat_timeout
        for node_id in self.db.stale_nodes(cutoff):
            self.db.set_node_status(node_id, "OFFLINE")
            self.db.execute(
                "UPDATE nodes SET cpu_reserved=0, mem_reserved_mb=0 WHERE node_id=?", (node_id,)
            )
            logger.warning("node %s missed heartbeats -> OFFLINE", node_id)
            for artifact in self.db.artifacts_by_builder(node_id):
                logger.warning(
                    "builder %s went offline mid-build; resetting artifact %s",
                    node_id,
                    artifact["build_hash"][:12],
                )
                self.db.delete_artifact(str(artifact["build_hash"]))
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
            try:
                self._merge_metrics(group, slot["slot_id"], event)
            except Exception:  # metrics must never swallow a completion event
                logger.exception("metrics merge failed for slot %s", slot["slot_id"])
            if event.state == "SUCCEEDED":
                self._maybe_complete_group(group["group_id"], now)
            else:
                reason = event.message or (
                    f"slot {slot['slot_id']} failed (exit {event.exit_code})"
                )
                self._abort_group(group, now, status="FAILED", reason=reason)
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
                    metrics = adapter.parse_metrics(
                        Path(tmp),
                        int(event.exit_code or 0),
                        _unjson(group["params_json"], {}),
                    )
            except Exception:  # missing/corrupt archive must not kill the scheduler
                logger.exception("failed to extract metrics for slot %s", slot_id)
        if metrics is None:
            if event.exit_code is None:
                return
            metrics = {"exit_code": event.exit_code, "ok": event.exit_code == 0}

        # Slot events are handled concurrently by the threadpool, so the
        # read-modify-write of metrics_json must happen inside one transaction
        # or the last writer silently drops the other rank's metrics.
        with self.db.tx() as conn:
            row = conn.execute(
                "SELECT metrics_json FROM task_groups WHERE group_id=?", (group["group_id"],)
            ).fetchone()
            current = _unjson(row["metrics_json"], {}) if row is not None else {}
            slots_metrics: dict[str, Any] = dict(current.get("slots", {}))
            slots_metrics[str(slot["rank"])] = metrics
            summary: dict[str, Any] = {
                "slots": slots_metrics,
                "ok": all(bool(m.get("ok")) for m in slots_metrics.values()) if slots_metrics else None,
            }
            durations = [
                m.get("duration_sec")
                for m in slots_metrics.values()
                if isinstance(m.get("duration_sec"), (int, float))
            ]
            if durations:
                summary["duration_sec"] = round(max(durations), 3)
            conn.execute(
                "UPDATE task_groups SET metrics_json=? WHERE group_id=?",
                (_json(summary), group["group_id"]),
            )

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
        """Two-phase scheduling: gangs first, then single-node tasks.

        Gangs are scheduled first so a stream of single-node work can never
        starve a K-node job. When a gang cannot gather K nodes *because of
        single-node load* (but the fabric is physically large enough), its
        fabric is "held" for the rest of this tick and single-node tasks are
        steered to other nodes.
        """
        groups = self.db.pending_groups(limit=256)
        gangs = [g for g in groups if int(g["gang_size"]) > 1]
        singles = [g for g in groups if int(g["gang_size"]) == 1]
        held = self._schedule_phase(gangs, now, held_fabrics=frozenset())
        if held:
            logger.info("fabric hold this tick: %s", sorted(held))
        self._schedule_phase(singles, now, held_fabrics=held)

    def _schedule_phase(
        self, groups: list[Any], now: float, held_fabrics: frozenset[str]
    ) -> frozenset[str]:
        held: set[str] = set()
        for group in groups:
            experiment = self.db.get_experiment(group["exp_id"])
            if experiment is None:
                continue
            sim_type = experiment["sim_type"]
            params = _unjson(group["params_json"], {})
            gang_size = int(group["gang_size"])
            try:
                adapter = get_adapter(sim_type)
                resources = adapter.plan_resources(params)
                build_plan = self._build_plan_for(group, experiment, adapter)
            except Exception:
                logger.exception("cannot plan group %s", group["group_id"])
                continue

            strategy = str(params.get("strategy") or build_plan.strategy)
            candidates = self._eligible_nodes(group, sim_type, resources)
            if len(candidates) < gang_size:
                physical = self._eligible_nodes(
                    group, sim_type, resources, ignore_capacity=True
                )
                if gang_size > 1 and group["required_fabric"] and len(physical) >= gang_size:
                    held.add(str(group["required_fabric"]))
                continue

            if gang_size == 1 and held_fabrics:
                candidates = [
                    row
                    for row in candidates
                    if not (set(self.db.node_dict(row)["fabrics"]) & held_fabrics)
                ]
                if not candidates:
                    continue

            env_sig, chosen = self._same_env_sig(candidates, gang_size)
            if chosen is None:
                continue

            build_hash: str | None = None
            if strategy == "builder_distribute":
                build_hash, artifact_path, waiting = self._ensure_artifact(
                    group, experiment, chosen, build_plan, resources, env_sig, now
                )
                if waiting:
                    if gang_size > 1 and group["required_fabric"]:
                        held.add(str(group["required_fabric"]))
                    continue
                if artifact_path is None and build_hash is None:
                    continue

            self._reserve_group(group, experiment, chosen, now, build_hash=build_hash)

        return frozenset(held)

    def _apply_build_overrides(self, build_plan: Any, params: dict[str, Any]) -> Any:
        """Honour project-declared ``build.subdir`` / ``configure_cmd`` / ``build_cmd``."""
        subdir = str(params.get("subdir") or "").strip("/")
        configure = params.get("configure_cmd")
        build = params.get("build_cmd")
        pre = params.get("pre_build_cmd")
        preserve = params.get("preserve_paths")
        if preserve:
            build_plan.preserve_paths = [str(p) for p in preserve]
        if params.get("build_cores"):
            build_plan.build_cores = max(1, int(params["build_cores"]))
        if params.get("build_mem_mb"):
            build_plan.build_mem_mb = max(64, int(params["build_mem_mb"]))
        # Files excluded from the snapshot are generated locally; keep them so a
        # sync neither deletes them nor churns their mtime on every build.
        excluded = params.get("fingerprint_exclude") or []
        if excluded:
            preserve_list = list(build_plan.preserve_paths)
            for pattern in excluded:
                pattern = str(pattern).strip()
                if pattern and pattern not in preserve_list:
                    preserve_list.append(pattern)
            build_plan.preserve_paths = preserve_list
        if configure or build or pre:
            parts = ["set -eu"]
            if pre:
                parts.append(str(pre).rstrip("\n"))
            if subdir:
                parts.append(f"cd {shlex.quote(subdir)}")
            if configure:
                guard = str(params.get("configure_if") or "build")
                parts.append(
                    f"if [ ! -e {shlex.quote(guard)} ]; then " + join_cmd(list(configure)) + "; fi"
                )
            if build:
                parts.append(join_cmd(list(build)))
            elif not configure:
                # no explicit build step: append the adapter's default body
                default = build_plan.compile_cmd[-1] if build_plan.compile_cmd else ""
                body = default.split("\n", 1)[1] if "\n" in default else default
                if body.strip():
                    parts.append(body.rstrip("\n"))
            build_plan.compile_cmd = ["/bin/sh", "-c", "\n".join(parts) + "\n"]
        elif subdir and build_plan.compile_cmd:
            script = build_plan.compile_cmd[-1]
            body = script.split("\n", 1)[1] if "\n" in script else script
            build_plan.compile_cmd = [
                "/bin/sh", "-c", f"set -eu\ncd {shlex.quote(subdir)}\n{body}"
            ]
        return build_plan

    def _build_plan_for(self, group: Any, experiment: Any, adapter: Any) -> Any:
        snapshot = SnapshotMeta(
            tree_hash=experiment["tree_hash"],
            repo_id=self._snapshot_repo_id(experiment["tree_hash"], experiment["sim_type"]),
            sim_type=experiment["sim_type"],
            stream_key=experiment["stream_key"],
            origin_host="control-plane",
            origin_path="/",
        )
        plan = adapter.make_build_plan(
            snapshot, experiment["build_profile"], int(group["cores_per_slot"])
        )
        plan = self._apply_build_overrides(plan, _unjson(group["params_json"], {}))
        plan.build_fingerprint = self._build_fingerprint(plan)
        return plan

    @staticmethod
    def _build_fingerprint(plan: Any) -> str:
        """Stable hash of everything that changes *how* a tree is compiled."""
        material = json.dumps(
            {
                "compile_cmd": list(plan.compile_cmd),
                "env": dict(plan.env),
                "preserve_paths": list(plan.preserve_paths),
                "build_cores": int(plan.build_cores),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    def _snapshot_repo_id(self, tree_hash: str, fallback: str) -> str:
        row = self.db.query_one("SELECT repo_id FROM snapshots WHERE tree_hash=?", (tree_hash,))
        return str(row["repo_id"]) if row is not None else fallback

    @staticmethod
    def _node_env_sig(node: dict[str, Any]) -> str:
        return f"{node['os']}/{node['arch']}/{node['libc_sig']}"

    def _same_env_sig(self, candidates: list[Any], gang_size: int) -> tuple[str | None, list[Any] | None]:
        """Pick K nodes that share one ``env_sig`` so a single artifact is valid."""
        if not candidates:
            return None, None
        if gang_size == 1:
            node = self.db.node_dict(candidates[0])
            return self._node_env_sig(node), [candidates[0]]
        buckets: dict[str, list[Any]] = {}
        order: list[str] = []
        for row in candidates:
            sig = self._node_env_sig(self.db.node_dict(row))
            if sig not in buckets:
                buckets[sig] = []
                order.append(sig)
            buckets[sig].append(row)
        for sig in order:
            if len(buckets[sig]) >= gang_size:
                return sig, buckets[sig][:gang_size]
        return None, None

    def _eligible_nodes(
        self,
        group: Any,
        sim_type: str,
        resources: Any,
        *,
        ignore_capacity: bool = False,
    ) -> list[Any]:
        """Hard filters + optional capacity check, best candidate first.

        Ordering is "fewest active slots, then most headroom", so a
        small-but-idle machine still receives work. Generic over any K >= 1.
        """
        gang_size = int(group["gang_size"])
        fabric = group["required_fabric"]
        # The task_groups row is the authoritative reservation contract (set at
        # submit time); adapter resources are only used for port planning.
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
            if gang_size > 1:
                if node["tier"] != "stable":
                    continue
                if not fabric or fabric not in node["fabrics"]:
                    continue
            avail_cpu = node["cpu_free"] - node["cpu_reserved"]
            avail_mem = node["mem_free_mb"] - node["mem_reserved_mb"]
            if not ignore_capacity and (avail_cpu < need_cpu or avail_mem < need_mem):
                continue
            cpu_total = max(1, node["cpu_total"])
            mem_total = max(1, node["mem_total_mb"])
            headroom = min(
                (max(0, avail_cpu) - need_cpu) / cpu_total,
                (max(0, avail_mem) - need_mem) / mem_total,
            )
            scored.append((active.get(node["node_id"], 0), headroom, node["node_id"], row))

        scored.sort(key=lambda item: (item[0], -item[1], item[2]))
        return [item[3] for item in scored]

    # =====================================================================
    # builder_distribute: single-flight artifact builds
    # =====================================================================
    def artifact_build_hash(
        self,
        tree_hash: str,
        sim_type: str,
        build_profile: str,
        env_sig: str,
        build_fingerprint: str = "",
    ) -> str:
        """Artifact identity: same source **and** same build recipe."""
        material = f"{tree_hash}{sim_type}{build_profile}{env_sig}{build_fingerprint}"
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    def _ensure_artifact(
        self,
        group: Any,
        experiment: Any,
        chosen: list[Any],
        build_plan: Any,
        resources: Any,
        env_sig: str | None,
        now: float,
    ) -> tuple[str | None, str | None, bool]:
        """Return ``(build_hash, artifact_path, waiting)``.

        Exactly one task triggers the build for a given ``build_hash``; every
        other group that needs it simply waits for the next tick.
        """
        if not env_sig:
            return None, None, True
        build_hash = self.artifact_build_hash(
            experiment["tree_hash"],
            experiment["sim_type"],
            experiment["build_profile"],
            env_sig,
            str(getattr(build_plan, "build_fingerprint", "") or ""),
        )
        row = self.db.get_artifact(build_hash)
        if row is not None:
            # Stamp the hash on the waiting group so a BUILD_FAILED event can
            # find (and fail) everything that depends on this artifact.
            if group["build_hash"] != build_hash:
                self.db.update_group(group["group_id"], build_hash=build_hash)
            if row["status"] == "READY":
                return build_hash, row["object_path"], False
            if row["status"] == "BUILDING":
                return build_hash, None, True
            self._fail_group_for_build(
                group,
                str(row["build_log_path"] or ""),
                f"artifact {build_hash[:12]} is FAILED",
                now,
            )
            return build_hash, None, True

        builder = self._pick_builder(chosen)
        if builder is None:
            return None, None, True
        builder_node = self.db.node_dict(builder)
        want_cpu = int(getattr(build_plan, "build_cores", DEFAULT_BUILD_CORES) or DEFAULT_BUILD_CORES)
        want_mem = int(getattr(build_plan, "build_mem_mb", DEFAULT_BUILD_MEM_MB) or DEFAULT_BUILD_MEM_MB)
        build_cpu = max(1, min(want_cpu, max(1, builder_node["cpu_free"] - builder_node["cpu_reserved"])))
        build_mem = min(want_mem, max(64, builder_node["mem_free_mb"] - builder_node["mem_reserved_mb"]))

        claimed = self.db.insert_artifact_if_absent(
            build_hash=build_hash,
            tree_hash=experiment["tree_hash"],
            sim_type=experiment["sim_type"],
            build_profile=experiment["build_profile"],
            env_sig=env_sig,
            strategy="builder_distribute",
            builder_node_id=builder_node["node_id"],
            reserved_cpu=build_cpu,
            reserved_mem_mb=build_mem,
            now=now,
        )
        if not claimed:
            self.db.update_group(group["group_id"], build_hash=build_hash)
            return build_hash, None, True

        self.db.update_group(group["group_id"], build_hash=build_hash)
        self.db.adjust_reservation(builder_node["node_id"], build_cpu, build_mem)
        snapshot_path = f"snapshots/{experiment['tree_hash']}.tar.zst"
        self.db.enqueue_command(
            builder_node["node_id"],
            "RUN_BUILD",
            {
                "build_hash": build_hash,
                "snapshot_path": snapshot_path,
                "build_plan": build_plan.model_dump(),
                "cores": build_cpu,
                "mem_mb": build_mem,
            },
            now,
        )
        logger.info(
            "artifact %s BUILDING on %s (%s)", build_hash[:12], builder_node["node_id"], env_sig
        )
        return build_hash, None, True

    def _pick_builder(self, candidates: list[Any]) -> Any | None:
        best: Any | None = None
        best_cpu = -1
        for row in candidates:
            node = self.db.node_dict(row)
            if node["tier"] != "stable":
                continue
            free = node["cpu_free"] - node["cpu_reserved"]
            if free > best_cpu:
                best, best_cpu = row, free
        return best

    def _fail_group_for_build(self, group: Any, log_path: str, message: str, now: float) -> None:
        if group["status"] != "PENDING":
            return
        self.db.update_group(
            group["group_id"],
            status="FAILED",
            finished_at=now,
            metrics_json=_json(
                {"build_failed": True, "message": message, "build_log": log_path or None}
            ),
        )
        self.db.finish_experiment_if_done(group["exp_id"], now)
        logger.error("group %s failed: %s", group["group_id"], message)

    def build_event(self, node_id: str, event: Any) -> None:
        now = self.clock()
        artifact = self.db.get_artifact(event.build_hash)
        if artifact is None or artifact["status"] != "BUILDING":
            logger.warning("build event for unknown/finished artifact %s", event.build_hash)
            return
        builder = str(artifact["builder_node_id"] or "")
        success = event.state == "BUILD_SUCCEEDED"
        with self.db.tx() as conn:
            conn.execute(
                """UPDATE artifacts SET status=?, object_path=?, build_log_path=?, updated_at=?
                   WHERE build_hash=?""",
                (
                    "READY" if success else "FAILED",
                    event.object_path if success else None,
                    event.log_path,
                    now,
                    event.build_hash,
                ),
            )
            if builder:
                conn.execute(
                    """UPDATE nodes SET cpu_reserved=MAX(0, cpu_reserved-?),
                                       mem_reserved_mb=MAX(0, mem_reserved_mb-?)
                       WHERE node_id=?""",
                    (
                        int(artifact["reserved_cpu"] or 0),
                        int(artifact["reserved_mem_mb"] or 0),
                        builder,
                    ),
                )
        if success:
            logger.info("artifact %s READY (%s)", event.build_hash[:12], event.object_path)
            return
        logger.error("artifact %s FAILED on %s: %s", event.build_hash[:12], node_id, event.message)
        for group in self.db.pending_groups_for_build(event.build_hash):
            self._fail_group_for_build(
                group,
                event.log_path or "",
                event.message or "artifact build failed",
                now,
            )

    def _reserve_group(
        self,
        group: Any,
        experiment: Any,
        nodes: list[Any],
        now: float,
        *,
        build_hash: str | None = None,
    ) -> None:
        group_id = group["group_id"]
        fabric = group["required_fabric"]
        deadline = now + self.settings.lease_ttl
        params = _unjson(group["params_json"], {})
        resources = get_adapter(experiment["sim_type"]).plan_resources(params)
        ports_needed = int(resources.ports_needed)
        self.db.update_group(
            group_id, status="LEASING", lease_deadline=deadline, build_hash=build_hash
        )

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
                    "ports_needed": ports_needed,
                    "fabric": fabric,
                    "fabric_ip": fabric_ip,
                    "tier": node["tier"],
                },
                now,
            )
        logger.info(
            "group %s LEASING on %s (ports_needed=%d, build=%s)",
            group_id,
            [self.db.node_dict(n)["node_id"] for n in nodes],
            ports_needed,
            (build_hash or "-")[:12],
        )

    def _start_group(self, group: Any, slots: list[Any], now: float) -> None:
        group_id = group["group_id"]
        # Claim LEASING -> RUNNING first: with K >= 2 the rank acks (and the
        # scheduler tick) arrive concurrently, and each would otherwise enqueue
        # its own START_SLOT, launching every rank twice on the same port.
        if not self.db.update_group_if_status(
            group_id, "LEASING", status="RUNNING", started_at=now, lease_deadline=None
        ):
            return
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
        build_plan = self._build_plan_for(group, experiment, adapter)
        snapshot_path = ""
        if build_plan.compile_cmd and experiment["tree_hash"] != "0" * 64:
            snapshot_path = f"snapshots/{experiment['tree_hash']}.tar.zst"

        artifact_path = ""
        group_build_hash = group["build_hash"] if "build_hash" in group.keys() else None
        if group_build_hash:
            artifact = self.db.get_artifact(str(group_build_hash))
            if artifact is not None and artifact["status"] == "READY":
                artifact_path = str(artifact["object_path"] or "")
            elif build_plan.strategy == "builder_distribute":
                self._abort_group(
                    group, now, status="FAILED", reason="artifact disappeared before start"
                )
                return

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
                    "artifact_object_path": artifact_path,
                    "build_hash": group_build_hash or "",
                    "run_plan": run_plan.model_dump(),
                    "build_plan": build_plan.model_dump(),
                },
                now,
            )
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
            node_row = self.db.get_node(slot["node_id"]) if slot["node_id"] else None
            node_online = node_row is not None and node_row["status"] == "ONLINE"
            # Gangs only abort surviving ranks (the lost node cannot act, and the
            # group is being requeued). A single-node job still queues the abort
            # so a returning worker cleans up its own zombie.
            if slot["status"] == "RUNNING" and abort_running and slot["lease_id"] and (
                node_online or int(group["gang_size"]) == 1
            ):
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
