"""SQLite WAL persistence layer for the NSaaS control plane.

The schema mirrors ``ARCHITECTURE.md`` §3 (plus the ``worker_commands`` queue
used for command delivery and the ``disk_floor_gb`` / ``nice_level`` node
fields agreed in the M1 design).

All access goes through a single connection guarded by an ``RLock``: the
control plane is a single-process service and this keeps lease reservation
transactions trivially serializable.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS schema_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes (
    node_id         TEXT PRIMARY KEY,
    hostname        TEXT NOT NULL,
    roles_json      TEXT NOT NULL,
    tier            TEXT NOT NULL,
    status          TEXT NOT NULL,
    os              TEXT NOT NULL,
    arch            TEXT NOT NULL,
    libc_sig        TEXT NOT NULL,
    control_url     TEXT,
    fabrics_json    TEXT NOT NULL,
    simulators_json TEXT NOT NULL,
    cpu_total       INTEGER NOT NULL,
    cpu_reserved    INTEGER NOT NULL DEFAULT 0,
    cpu_free        INTEGER NOT NULL,
    mem_total_mb    INTEGER NOT NULL,
    mem_reserved_mb INTEGER NOT NULL DEFAULT 0,
    mem_free_mb     INTEGER NOT NULL,
    disk_free_gb    INTEGER NOT NULL,
    disk_floor_gb   INTEGER NOT NULL DEFAULT 50,
    nice_level      INTEGER NOT NULL DEFAULT 0,
    agent_version   TEXT NOT NULL,
    last_heartbeat  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshots (
    tree_hash       TEXT PRIMARY KEY,
    repo_id         TEXT NOT NULL,
    sim_type        TEXT NOT NULL,
    stream_key      TEXT NOT NULL,
    origin_host     TEXT NOT NULL,
    origin_path     TEXT NOT NULL,
    git_branch      TEXT,
    git_commit      TEXT,
    object_path     TEXT NOT NULL,
    patch_path      TEXT,
    created_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS artifacts (
    build_hash      TEXT PRIMARY KEY,
    tree_hash       TEXT NOT NULL REFERENCES snapshots(tree_hash),
    sim_type        TEXT NOT NULL,
    build_profile   TEXT NOT NULL,
    env_sig         TEXT NOT NULL,
    strategy        TEXT NOT NULL,
    status          TEXT NOT NULL,
    builder_node_id TEXT,
    object_path     TEXT,
    build_log_path  TEXT,
    reserved_cpu    INTEGER NOT NULL DEFAULT 0,
    reserved_mem_mb INTEGER NOT NULL DEFAULT 0,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS experiments (
    exp_id          TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    sim_type        TEXT NOT NULL,
    tree_hash       TEXT NOT NULL,
    stream_key      TEXT NOT NULL,
    build_profile   TEXT NOT NULL,
    spec_yaml       TEXT NOT NULL,
    status          TEXT NOT NULL,
    created_by_host TEXT NOT NULL,
    created_at      REAL NOT NULL,
    finished_at     REAL
);

CREATE TABLE IF NOT EXISTS task_groups (
    group_id        TEXT PRIMARY KEY,
    exp_id          TEXT NOT NULL REFERENCES experiments(exp_id),
    run_hash        TEXT NOT NULL,
    params_json     TEXT NOT NULL,
    seed            INTEGER NOT NULL DEFAULT 0,
    gang_size       INTEGER NOT NULL DEFAULT 1,
    cores_per_slot  INTEGER NOT NULL DEFAULT 1,
    mem_mb_per_slot INTEGER NOT NULL DEFAULT 1024,
    required_fabric TEXT,
    required_os     TEXT DEFAULT 'linux',
    status          TEXT NOT NULL,
    cached_from_id  TEXT,
    build_hash      TEXT,
    metrics_json    TEXT,
    retry_count     INTEGER NOT NULL DEFAULT 0,
    max_retries     INTEGER NOT NULL DEFAULT 2,
    created_at      REAL NOT NULL,
    started_at      REAL,
    finished_at     REAL,
    lease_deadline  REAL
);

CREATE INDEX IF NOT EXISTS idx_task_groups_run_hash ON task_groups(run_hash, status);
CREATE INDEX IF NOT EXISTS idx_task_groups_exp_status ON task_groups(exp_id, status);

CREATE TABLE IF NOT EXISTS task_slots (
    slot_id         TEXT PRIMARY KEY,
    group_id        TEXT NOT NULL REFERENCES task_groups(group_id),
    rank            INTEGER NOT NULL,
    node_id         TEXT,
    lease_id        TEXT,
    fabric_ip       TEXT,
    allocated_ports TEXT,
    status          TEXT NOT NULL,
    exit_code       INTEGER,
    result_path     TEXT,
    log_path        TEXT,
    started_at      REAL,
    finished_at     REAL,
    cores           INTEGER NOT NULL DEFAULT 1,
    mem_mb          INTEGER NOT NULL DEFAULT 1024
);

CREATE INDEX IF NOT EXISTS idx_task_slots_group ON task_slots(group_id);
CREATE INDEX IF NOT EXISTS idx_task_slots_node ON task_slots(node_id, status);

CREATE TABLE IF NOT EXISTS worker_commands (
    command_id      TEXT PRIMARY KEY,
    node_id         TEXT NOT NULL,
    kind            TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    status          TEXT NOT NULL,
    created_at      REAL NOT NULL,
    delivered_at    REAL
);

CREATE INDEX IF NOT EXISTS idx_worker_commands_pending ON worker_commands(node_id, status);
"""


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def _unjson(value: str | None, default: Any) -> Any:
    if not value:
        return default
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return default


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:20]}"


class Database:
    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False, timeout=15.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=15000")

    # -- low level ---------------------------------------------------------
    def initialize(self) -> None:
        with self._lock:
            self._conn.executescript(SCHEMA)
            self._migrate()
            self._conn.execute(
                "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            self._conn.commit()

    def _migrate(self) -> None:
        """Additive migrations for databases created by earlier milestones."""
        additions = {
            "task_groups": [("build_hash", "TEXT")],
            "artifacts": [
                ("reserved_cpu", "INTEGER NOT NULL DEFAULT 0"),
                ("reserved_mem_mb", "INTEGER NOT NULL DEFAULT 0"),
            ],
        }
        for table, columns in additions.items():
            existing = {r["name"] for r in self._conn.execute(f"PRAGMA table_info({table})")}
            for name, ddl in columns:
                if name not in existing:
                    self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")

    def execute(self, sql: str, params: Iterable[Any] = ()) -> None:
        with self._lock:
            self._conn.execute(sql, tuple(params))
            self._conn.commit()

    def executemany(self, sql: str, rows: Iterable[Iterable[Any]]) -> None:
        with self._lock:
            self._conn.executemany(sql, [tuple(r) for r in rows])
            self._conn.commit()

    def query(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return list(self._conn.execute(sql, tuple(params)).fetchall())

    def query_one(self, sql: str, params: Iterable[Any] = ()) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(sql, tuple(params)).fetchone()

    @contextlib.contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """Run several statements in one SQLite transaction (single writer)."""
        with self._lock:
            try:
                yield self._conn
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # =====================================================================
    # nodes
    # =====================================================================
    def upsert_node(self, reg: Any, now: float) -> None:
        self.execute(
            """
            INSERT INTO nodes (
                node_id, hostname, roles_json, tier, status, os, arch, libc_sig,
                control_url, fabrics_json, simulators_json, cpu_total, cpu_reserved,
                cpu_free, mem_total_mb, mem_reserved_mb, mem_free_mb, disk_free_gb,
                disk_floor_gb, nice_level, agent_version, last_heartbeat
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(node_id) DO UPDATE SET
                hostname=excluded.hostname,
                roles_json=excluded.roles_json,
                tier=excluded.tier,
                os=excluded.os,
                arch=excluded.arch,
                libc_sig=excluded.libc_sig,
                control_url=excluded.control_url,
                fabrics_json=excluded.fabrics_json,
                simulators_json=excluded.simulators_json,
                cpu_total=excluded.cpu_total,
                mem_total_mb=excluded.mem_total_mb,
                disk_floor_gb=excluded.disk_floor_gb,
                nice_level=excluded.nice_level,
                agent_version=excluded.agent_version,
                last_heartbeat=excluded.last_heartbeat,
                status=CASE WHEN nodes.status='OFFLINE' THEN 'ONLINE' ELSE nodes.status END
            """,
            (
                reg.node_id,
                reg.hostname,
                _json(reg.roles),
                reg.tier,
                "ONLINE",
                reg.os,
                reg.arch,
                reg.libc_sig,
                reg.control_url,
                _json(reg.fabrics),
                _json(reg.simulators),
                reg.cpu_total,
                0,  # dynamic lease reservations only; the worker already excludes reserve_cpu from cpu_free
                max(0, reg.cpu_total - reg.reserve_cpu),
                reg.mem_total_mb,
                0,
                max(0, reg.mem_total_mb - reg.reserve_mem_mb),
                reg.disk_free_gb,
                reg.disk_floor_gb,
                reg.nice_level,
                reg.agent_version,
                now,
            ),
        )

    def touch_heartbeat(
        self,
        node_id: str,
        status: str,
        cpu_free: int,
        mem_free_mb: int,
        disk_free_gb: int,
        agent_version: str,
        now: float,
    ) -> bool:
        row = self.query_one("SELECT node_id FROM nodes WHERE node_id=?", (node_id,))
        if row is None:
            return False
        self.execute(
            """UPDATE nodes SET status=?, cpu_free=?, mem_free_mb=?, disk_free_gb=?,
                               agent_version=?, last_heartbeat=? WHERE node_id=?""",
            (status, cpu_free, mem_free_mb, disk_free_gb, agent_version, now, node_id),
        )
        return True

    def set_node_status(self, node_id: str, status: str) -> None:
        self.execute("UPDATE nodes SET status=? WHERE node_id=?", (status, node_id))

    def get_node(self, node_id: str) -> sqlite3.Row | None:
        return self.query_one("SELECT * FROM nodes WHERE node_id=?", (node_id,))

    def reconcile_reservations(self) -> None:
        """Rebuild nodes.cpu_reserved/mem_reserved_mb from live slot rows.

        Runs at startup so a crash between "lease reserved" and "slot finished"
        can never leave phantom capacity behind.
        """
        with self._lock:
            self._conn.execute(
                "UPDATE nodes SET cpu_reserved=0, mem_reserved_mb=0"
            )
            self._conn.execute(
                """UPDATE nodes SET
                       cpu_reserved = COALESCE((
                           SELECT SUM(s.cores) FROM task_slots s
                           WHERE s.node_id = nodes.node_id
                             AND s.status IN ('PENDING','RESERVED','BUILDING')), 0),
                       mem_reserved_mb = COALESCE((
                           SELECT SUM(s.mem_mb) FROM task_slots s
                           WHERE s.node_id = nodes.node_id
                             AND s.status IN ('PENDING','RESERVED','BUILDING')), 0)"""
            )
            self._conn.commit()

    def active_slot_counts(self) -> dict[str, int]:
        rows = self.query(
            """SELECT node_id, COUNT(*) AS n FROM task_slots
               WHERE status IN ('PENDING','RESERVED','BUILDING','RUNNING')
               GROUP BY node_id"""
        )
        return {str(r["node_id"]): int(r["n"]) for r in rows if r["node_id"]}

    def list_nodes(self) -> list[sqlite3.Row]:
        return self.query("SELECT * FROM nodes ORDER BY node_id")

    def stale_nodes(self, cutoff: float) -> list[str]:
        return [
            r["node_id"]
            for r in self.query(
                "SELECT node_id FROM nodes WHERE status!='OFFLINE' AND last_heartbeat < ?", (cutoff,)
            )
        ]

    def adjust_reservation(self, node_id: str, dcpu: int, dmem: int) -> None:
        self.execute(
            """UPDATE nodes SET cpu_reserved = MAX(0, cpu_reserved + ?),
                               mem_reserved_mb = MAX(0, mem_reserved_mb + ?)
               WHERE node_id=?""",
            (dcpu, dmem, node_id),
        )

    # =====================================================================
    # experiments / groups / slots
    # =====================================================================
    def create_experiment(
        self,
        *,
        exp_id: str,
        name: str,
        sim_type: str,
        tree_hash: str,
        stream_key: str,
        build_profile: str,
        spec_yaml: str,
        created_by_host: str,
        now: float,
    ) -> None:
        self.execute(
            """INSERT INTO experiments (exp_id, name, sim_type, tree_hash, stream_key,
                build_profile, spec_yaml, status, created_by_host, created_at)
               VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (
                exp_id,
                name,
                sim_type,
                tree_hash,
                stream_key,
                build_profile,
                spec_yaml,
                "RUNNING",
                created_by_host,
                now,
            ),
        )

    def create_group(
        self,
        *,
        group_id: str,
        exp_id: str,
        run_hash: str,
        params: dict[str, Any],
        seed: int,
        gang_size: int,
        cores_per_slot: int,
        mem_mb_per_slot: int,
        required_fabric: str | None,
        required_os: str,
        now: float,
        max_retries: int = 2,
        status: str = "PENDING",
        cached_from_id: str | None = None,
        build_hash: str | None = None,
    ) -> None:
        finished_at = now if status in {"CACHED", "SUCCEEDED", "FAILED"} else None
        self.execute(
            """INSERT INTO task_groups (group_id, exp_id, run_hash, params_json, seed,
                gang_size, cores_per_slot, mem_mb_per_slot, required_fabric, required_os,
                status, cached_from_id, build_hash, retry_count, max_retries, created_at, finished_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                group_id,
                exp_id,
                run_hash,
                _json(params),
                seed,
                gang_size,
                cores_per_slot,
                mem_mb_per_slot,
                required_fabric,
                required_os,
                status,
                cached_from_id,
                build_hash,
                0,
                max_retries,
                now,
                finished_at,
            ),
        )

    def create_slot(
        self,
        *,
        slot_id: str,
        group_id: str,
        rank: int,
        node_id: str | None,
        lease_id: str | None,
        cores: int,
        mem_mb: int,
    ) -> None:
        self.execute(
            """INSERT INTO task_slots (slot_id, group_id, rank, node_id, lease_id,
                allocated_ports, status, cores, mem_mb)
               VALUES (?,?,?,?,?,?,?,?,?)""",
            (slot_id, group_id, rank, node_id, lease_id, _json([]), "PENDING", cores, mem_mb),
        )

    def update_group(self, group_id: str, **fields: Any) -> None:
        if not fields:
            return
        sets = ", ".join(f"{k}=?" for k in fields)
        self.execute(f"UPDATE task_groups SET {sets} WHERE group_id=?", (*fields.values(), group_id))

    def update_group_if_status(self, group_id: str, expected: str, **fields: Any) -> bool:
        """Compare-and-set on task_groups.status; True only for the winner.

        Concurrent lease acks (and the scheduler tick) can all observe
        "all slots RESERVED" and would otherwise start the same gang twice.
        """
        sets = ", ".join(f"{k}=?" for k in fields)
        with self._lock:
            cur = self._conn.execute(
                f"UPDATE task_groups SET {sets} WHERE group_id=? AND status=?",
                (*fields.values(), group_id, expected),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def update_slot(self, slot_id: str, **fields: Any) -> None:
        if not fields:
            return
        sets = ", ".join(f"{k}=?" for k in fields)
        self.execute(f"UPDATE task_slots SET {sets} WHERE slot_id=?", (*fields.values(), slot_id))

    def get_group(self, group_id: str) -> sqlite3.Row | None:
        return self.query_one("SELECT * FROM task_groups WHERE group_id=?", (group_id,))

    def get_experiment(self, exp_id: str) -> sqlite3.Row | None:
        return self.query_one("SELECT * FROM experiments WHERE exp_id=?", (exp_id,))

    def get_slot(self, slot_id: str) -> sqlite3.Row | None:
        return self.query_one("SELECT * FROM task_slots WHERE slot_id=?", (slot_id,))

    def slot_by_lease(self, lease_id: str) -> sqlite3.Row | None:
        return self.query_one("SELECT * FROM task_slots WHERE lease_id=?", (lease_id,))

    def slots_for_group(self, group_id: str) -> list[sqlite3.Row]:
        return self.query("SELECT * FROM task_slots WHERE group_id=? ORDER BY rank", (group_id,))

    def groups_for_experiment(self, exp_id: str) -> list[sqlite3.Row]:
        return self.query("SELECT * FROM task_groups WHERE exp_id=? ORDER BY created_at", (exp_id,))

    def pending_groups(self, limit: int = 50) -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM task_groups WHERE status='PENDING' ORDER BY created_at LIMIT ?", (limit,)
        )

    def leasing_groups(self) -> list[sqlite3.Row]:
        return self.query("SELECT * FROM task_groups WHERE status='LEASING'")

    def running_groups(self) -> list[sqlite3.Row]:
        return self.query("SELECT * FROM task_groups WHERE status IN ('RUNNING','LEASING')")

    def slots_on_node(self, node_id: str, statuses: tuple[str, ...] = ("RUNNING", "RESERVED")) -> list[sqlite3.Row]:
        marks = ",".join("?" for _ in statuses)
        return self.query(
            f"SELECT * FROM task_slots WHERE node_id=? AND status IN ({marks})", (node_id, *statuses)
        )

    def delete_slots_for_group(self, group_id: str) -> None:
        self.execute("DELETE FROM task_slots WHERE group_id=?", (group_id,))

    def count_groups(self, exp_id: str) -> dict[str, int]:
        rows = self.query(
            "SELECT status, COUNT(*) AS n FROM task_groups WHERE exp_id=? GROUP BY status", (exp_id,)
        )
        return {r["status"]: int(r["n"]) for r in rows}

    def finish_experiment_if_done(self, exp_id: str, now: float) -> None:
        rows = self.query("SELECT status FROM task_groups WHERE exp_id=?", (exp_id,))
        if not rows:
            return
        terminal = {"SUCCEEDED", "FAILED", "CACHED", "CANCELLED"}
        if all(r["status"] in terminal for r in rows):
            statuses = {r["status"] for r in rows}
            status = "COMPLETED" if statuses <= {"SUCCEEDED", "CACHED"} else "FAILED"
            if statuses == {"CANCELLED"}:
                status = "CANCELLED"
            self.execute(
                "UPDATE experiments SET status=?, finished_at=? WHERE exp_id=?", (status, now, exp_id)
            )

    # =====================================================================
    # artifacts (builder_distribute)
    # =====================================================================
    def get_artifact(self, build_hash: str) -> sqlite3.Row | None:
        return self.query_one("SELECT * FROM artifacts WHERE build_hash=?", (build_hash,))

    def insert_artifact_if_absent(
        self,
        *,
        build_hash: str,
        tree_hash: str,
        sim_type: str,
        build_profile: str,
        env_sig: str,
        strategy: str,
        builder_node_id: str | None,
        reserved_cpu: int,
        reserved_mem_mb: int,
        now: float,
    ) -> bool:
        """Single-flight claim: True only for the caller that created the row."""
        with self._lock:
            cursor = self._conn.execute(
                """INSERT OR IGNORE INTO artifacts
                   (build_hash, tree_hash, sim_type, build_profile, env_sig, strategy,
                    status, builder_node_id, object_path, build_log_path,
                    reserved_cpu, reserved_mem_mb, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    build_hash,
                    tree_hash,
                    sim_type,
                    build_profile,
                    env_sig,
                    strategy,
                    "BUILDING",
                    builder_node_id,
                    None,
                    None,
                    reserved_cpu,
                    reserved_mem_mb,
                    now,
                    now,
                ),
            )
            self._conn.commit()
            return cursor.rowcount == 1

    def mark_artifact_ready(
        self, build_hash: str, object_path: str, log_path: str | None, now: float
    ) -> None:
        self.execute(
            """UPDATE artifacts SET status='READY', object_path=?, build_log_path=?,
                                   updated_at=? WHERE build_hash=?""",
            (object_path, log_path, now, build_hash),
        )

    def mark_artifact_failed(
        self, build_hash: str, log_path: str | None, now: float
    ) -> None:
        self.execute(
            """UPDATE artifacts SET status='FAILED', build_log_path=?, updated_at=?
               WHERE build_hash=?""",
            (log_path, now, build_hash),
        )

    def delete_artifact(self, build_hash: str) -> None:
        self.execute("DELETE FROM artifacts WHERE build_hash=?", (build_hash,))

    def artifacts_by_builder(self, node_id: str, status: str = "BUILDING") -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM artifacts WHERE builder_node_id=? AND status=?", (node_id, status)
        )

    def pending_groups_for_build(self, build_hash: str) -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM task_groups WHERE build_hash=? AND status='PENDING'", (build_hash,)
        )

    # =====================================================================
    # worker command queue
    # =====================================================================
    def enqueue_command(self, node_id: str, kind: str, payload: dict[str, Any], now: float) -> str:
        command_id = new_id("cmd")
        self.execute(
            """INSERT INTO worker_commands (command_id, node_id, kind, payload_json, status, created_at)
               VALUES (?,?,?,?,?,?)""",
            (command_id, node_id, kind, _json(payload), "PENDING", now),
        )
        return command_id

    def claim_commands(self, node_id: str, limit: int, now: float) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """SELECT * FROM worker_commands WHERE node_id=? AND status='PENDING'
                   ORDER BY created_at LIMIT ?""",
                (node_id, limit),
            ).fetchall()
            claimed: list[dict[str, Any]] = []
            for row in rows:
                self._conn.execute(
                    "UPDATE worker_commands SET status='DELIVERED', delivered_at=? WHERE command_id=?",
                    (now, row["command_id"]),
                )
                claimed.append(
                    {
                        "command_id": row["command_id"],
                        "kind": row["kind"],
                        "payload": _unjson(row["payload_json"], {}),
                    }
                )
            self._conn.commit()
            return claimed

    def pending_command_count(self, node_id: str) -> int:
        row = self.query_one(
            "SELECT COUNT(*) AS n FROM worker_commands WHERE node_id=? AND status='PENDING'", (node_id,)
        )
        return int(row["n"]) if row else 0

    def purge_commands_for_node(self, node_id: str) -> None:
        self.execute("DELETE FROM worker_commands WHERE node_id=? AND status!='PENDING'", (node_id,))

    # =====================================================================
    # helpers
    # =====================================================================
    def node_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "node_id": row["node_id"],
            "hostname": row["hostname"],
            "roles": _unjson(row["roles_json"], []),
            "tier": row["tier"],
            "status": row["status"],
            "os": row["os"],
            "arch": row["arch"],
            "libc_sig": row["libc_sig"],
            "fabrics": _unjson(row["fabrics_json"], {}),
            "simulators": _unjson(row["simulators_json"], []),
            "cpu_total": row["cpu_total"],
            "cpu_reserved": row["cpu_reserved"],
            "cpu_free": row["cpu_free"],
            "mem_total_mb": row["mem_total_mb"],
            "mem_reserved_mb": row["mem_reserved_mb"],
            "mem_free_mb": row["mem_free_mb"],
            "disk_free_gb": row["disk_free_gb"],
            "disk_floor_gb": row["disk_floor_gb"],
            "nice_level": row["nice_level"],
            "agent_version": row["agent_version"],
            "last_heartbeat": row["last_heartbeat"],
        }

    def slot_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "slot_id": row["slot_id"],
            "group_id": row["group_id"],
            "rank": row["rank"],
            "node_id": row["node_id"],
            "lease_id": row["lease_id"],
            "fabric_ip": row["fabric_ip"],
            "allocated_ports": _unjson(row["allocated_ports"], []),
            "status": row["status"],
            "exit_code": row["exit_code"],
            "result_path": row["result_path"],
            "log_path": row["log_path"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }

    def group_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "group_id": row["group_id"],
            "exp_id": row["exp_id"],
            "run_hash": row["run_hash"],
            "params": _unjson(row["params_json"], {}),
            "seed": row["seed"],
            "gang_size": row["gang_size"],
            "cores_per_slot": row["cores_per_slot"],
            "mem_mb_per_slot": row["mem_mb_per_slot"],
            "required_fabric": row["required_fabric"],
            "required_os": row["required_os"],
            "status": row["status"],
            "cached_from_id": row["cached_from_id"],
            "build_hash": row["build_hash"],
            "retry_count": row["retry_count"],
            "max_retries": row["max_retries"],
            "metrics": _unjson(row["metrics_json"], None),
            "created_at": row["created_at"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "slots": [self.slot_dict(s) for s in self.slots_for_group(row["group_id"])],
        }


def now() -> float:
    return time.time()
