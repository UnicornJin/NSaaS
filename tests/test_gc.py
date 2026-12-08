"""Control-plane storage GC: retention, watermark, and the LIVE-data invariant."""

from __future__ import annotations

from control_plane.db import Database
from control_plane.gc import collect_garbage
from control_plane.store import ObjectStore
from tests.conftest import FakeClock, create_experiment, create_snapshot


def _seed_artifact(db: Database, build_hash: str, tree_hash: str, created_at: float) -> None:
    db.execute(
        """INSERT INTO artifacts (build_hash, tree_hash, sim_type, build_profile, env_sig,
               strategy, status, builder_node_id, object_path, build_log_path,
               reserved_cpu, reserved_mem_mb, created_at, updated_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            build_hash,
            tree_hash,
            "cmake",
            "Release",
            "linux/amd64/glibc-2.35",
            "builder_distribute",
            "READY",
            "node-a",
            f"artifacts/{build_hash}.tar.zst",
            None,
            0,
            0,
            created_at,
            created_at,
        ),
    )


def test_gc_deletes_expired_but_protects_live(
    db: Database, store: ObjectStore, clock: FakeClock
) -> None:
    old_tree = "a" * 64
    live_tree = "b" * 64
    create_snapshot(db, old_tree)
    create_snapshot(db, live_tree)
    store.put_bytes(f"snapshots/{old_tree}.tar.zst", b"old-snapshot")
    store.put_bytes(f"snapshots/{live_tree}.tar.zst", b"live-snapshot")

    _seed_artifact(db, "c" * 64, old_tree, 0.0)
    _seed_artifact(db, "d" * 64, live_tree, 0.0)
    store.put_bytes(f"artifacts/{'c' * 64}.tar.zst", b"old-artifact")
    store.put_bytes(f"artifacts/{'d' * 64}.tar.zst", b"live-artifact")

    # A live experiment pins live_tree.
    create_experiment(db, clock, name="live", sim_type="cmake", tree_hash=live_tree)

    stats = collect_garbage(db, store, keep_days=0.0, floor_gb=0.0, dry_run=False, clock=clock)

    assert old_tree in stats.snapshots_deleted
    assert live_tree not in stats.snapshots_deleted
    assert "c" * 64 in stats.artifacts_deleted
    assert "d" * 64 not in stats.artifacts_deleted
    assert db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (old_tree,)) is None
    assert db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (live_tree,)) is not None
    assert not store.exists(f"snapshots/{old_tree}.tar.zst")
    assert store.exists(f"snapshots/{live_tree}.tar.zst")


def test_gc_dry_run_changes_nothing(db: Database, store: ObjectStore, clock: FakeClock) -> None:
    tree = "e" * 64
    create_snapshot(db, tree)
    store.put_bytes(f"snapshots/{tree}.tar.zst", b"payload")

    stats = collect_garbage(db, store, keep_days=0.0, floor_gb=0.0, dry_run=True, clock=clock)

    assert tree in stats.snapshots_deleted  # reported
    assert db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (tree,)) is not None
    assert store.exists(f"snapshots/{tree}.tar.zst")
    assert stats.bytes_freed > 0


def test_gc_protects_building_artifact(db: Database, store: ObjectStore, clock: FakeClock) -> None:
    tree = "f" * 64
    create_snapshot(db, tree)
    _seed_artifact(db, "9" * 64, tree, 0.0)
    # Flip the artifact to BUILDING: it must survive even with keep_days=0.
    db.execute("UPDATE artifacts SET status='BUILDING' WHERE build_hash=?", ("9" * 64,))

    stats = collect_garbage(db, store, keep_days=0.0, floor_gb=0.0, dry_run=False, clock=clock)

    assert "9" * 64 not in stats.artifacts_deleted
    assert stats.protected_artifacts == 1
    # The snapshot of a BUILDING artifact is pinned too.
    assert tree not in stats.snapshots_deleted


def test_gc_watermark_evicts_oldest(db: Database, store: ObjectStore, clock: FakeClock) -> None:
    trees = ["1" * 64, "2" * 64]
    for idx, tree in enumerate(trees):
        create_snapshot(db, tree)
        store.put_bytes(f"snapshots/{tree}.tar.zst", b"x" * 1024)
        db.execute("UPDATE snapshots SET created_at=? WHERE tree_hash=?", (float(idx), tree))

    # Impossible floor forces the watermark path even though nothing is expired.
    stats = collect_garbage(db, store, keep_days=3650.0, floor_gb=10**9, dry_run=True, clock=clock)

    assert stats.triggered_by == "watermark"
    assert stats.snapshots_deleted  # oldest first
    assert stats.snapshots_deleted[0] == "1" * 64
