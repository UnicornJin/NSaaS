"""Storage garbage collection for the Control Plane object store.

Two triggers, one policy:

* **Retention** — objects older than ``keep_days`` are candidates.
* **Watermark** — when free space drops below ``floor_gb``, the oldest
  candidates are evicted (regardless of age) until the watermark is met.

Hard invariant: anything a live experiment depends on is never deleted —
snapshots referenced by a non-terminal experiment, artifacts an unfinished
group is waiting for, and artifacts still ``BUILDING``.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from control_plane.db import Database
from control_plane.store import ObjectStore

TERMINAL_GROUP_STATES = {"SUCCEEDED", "FAILED", "CACHED", "CANCELLED"}
TERMINAL_EXPERIMENT_STATES = {"COMPLETED", "FAILED", "CANCELLED"}


@dataclass(slots=True)
class GcStats:
    dry_run: bool
    keep_days: float
    floor_gb: float
    free_gb_before: float
    free_gb_after: float
    snapshots_deleted: list[str] = field(default_factory=list)
    artifacts_deleted: list[str] = field(default_factory=list)
    bytes_freed: int = 0
    snapshots_kept: int = 0
    artifacts_kept: int = 0
    protected_snapshots: int = 0
    protected_artifacts: int = 0
    triggered_by: str = "retention"

    def as_dict(self) -> dict[str, Any]:
        return {
            "dry_run": self.dry_run,
            "keep_days": self.keep_days,
            "floor_gb": self.floor_gb,
            "free_gb_before": round(self.free_gb_before, 2),
            "free_gb_after": round(self.free_gb_after, 2),
            "triggered_by": self.triggered_by,
            "snapshots_deleted": self.snapshots_deleted,
            "artifacts_deleted": self.artifacts_deleted,
            "bytes_freed": self.bytes_freed,
            "megabytes_freed": round(self.bytes_freed / 1024**2, 1),
            "snapshots_kept": self.snapshots_kept,
            "artifacts_kept": self.artifacts_kept,
            "protected_snapshots": self.protected_snapshots,
            "protected_artifacts": self.protected_artifacts,
        }


def _remove_object(store: ObjectStore, object_path: str | None, dry_run: bool) -> int:
    if not object_path:
        return 0
    try:
        target = store.resolve(object_path)
    except ValueError:
        return 0
    if not target.is_file():
        return 0
    size = target.stat().st_size
    if not dry_run:
        target.unlink(missing_ok=True)
    return size


def protected_sets(db: Database) -> tuple[set[str], set[str]]:
    """Return ``(protected_tree_hashes, protected_build_hashes)``."""
    protected_trees: set[str] = set()
    protected_builds: set[str] = set()

    for row in db.query("SELECT exp_id, tree_hash, status FROM experiments"):
        if row["status"] not in TERMINAL_EXPERIMENT_STATES:
            protected_trees.add(str(row["tree_hash"]))

    for row in db.query(
        "SELECT build_hash, exp_id, status FROM task_groups WHERE status NOT IN ('SUCCEEDED','FAILED','CACHED','CANCELLED')"
    ):
        if row["build_hash"]:
            protected_builds.add(str(row["build_hash"]))
        exp = db.get_experiment(str(row["exp_id"]))
        if exp is not None:
            protected_trees.add(str(exp["tree_hash"]))

    for row in db.query("SELECT build_hash, tree_hash, status FROM artifacts"):
        if row["status"] == "BUILDING":
            protected_builds.add(str(row["build_hash"]))
            protected_trees.add(str(row["tree_hash"]))
        elif row["build_hash"] in protected_builds:
            protected_trees.add(str(row["tree_hash"]))

    return protected_trees, protected_builds


def collect_garbage(
    db: Database,
    store: ObjectStore,
    *,
    keep_days: float = 14.0,
    floor_gb: float = 80.0,
    dry_run: bool = False,
    clock: Any = time.time,
) -> GcStats:
    now = float(clock())
    free_before = store.free_gb()
    stats = GcStats(
        dry_run=dry_run,
        keep_days=keep_days,
        floor_gb=floor_gb,
        free_gb_before=free_before,
        free_gb_after=free_before,
    )
    protected_trees, protected_builds = protected_sets(db)

    artifacts = db.query("SELECT * FROM artifacts ORDER BY created_at ASC")
    snapshots = db.query("SELECT * FROM snapshots ORDER BY created_at ASC")
    def artifact_protected(row: Any) -> bool:
        # Pinned by a live group waiting on it, still building, or built from a
        # source tree a live experiment depends on.
        return str(row["build_hash"]) in protected_builds or str(row["tree_hash"]) in protected_trees

    stats.protected_artifacts = sum(1 for a in artifacts if artifact_protected(a))
    stats.protected_snapshots = sum(1 for s in snapshots if s["tree_hash"] in protected_trees)

    # Candidate ordering: oldest first, artifacts before snapshots for the same age.
    candidates: list[tuple[float, str, Any]] = []
    for row in artifacts:
        if artifact_protected(row):
            continue
        candidates.append((float(row["created_at"]), "artifact", row))
    for row in snapshots:
        if str(row["tree_hash"]) in protected_trees:
            continue
        candidates.append((float(row["created_at"]), "snapshot", row))
    candidates.sort(key=lambda item: (item[0], 0 if item[1] == "artifact" else 1))

    cutoff = now - keep_days * 86400.0
    free_now = free_before
    if free_now < floor_gb:
        stats.triggered_by = "watermark"
        chosen = candidates  # evict oldest until the watermark is satisfied
    else:
        chosen = [c for c in candidates if c[0] < cutoff]

    for _created_at, kind, row in chosen:
        if stats.triggered_by == "watermark" and free_now >= floor_gb:
            break
        if kind == "artifact":
            freed = _remove_object(store, row["object_path"], dry_run)
            if not dry_run:
                db.execute("DELETE FROM artifacts WHERE build_hash=?", (row["build_hash"],))
            stats.artifacts_deleted.append(str(row["build_hash"]))
        else:
            freed = _remove_object(store, row["object_path"], dry_run)
            freed += _remove_object(store, row["patch_path"], dry_run)
            if not dry_run:
                db.execute("DELETE FROM snapshots WHERE tree_hash=?", (row["tree_hash"],))
            stats.snapshots_deleted.append(str(row["tree_hash"]))
        stats.bytes_freed += freed
        free_now += freed / 1024**3

    stats.free_gb_after = free_now if dry_run else store.free_gb()
    stats.artifacts_kept = len(artifacts) - len(stats.artifacts_deleted)
    stats.snapshots_kept = len(snapshots) - len(stats.snapshots_deleted)
    return stats
