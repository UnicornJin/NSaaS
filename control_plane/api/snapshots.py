"""Source snapshot endpoints (dedup check + streamed upload).

Flow used by ``nsaas submit``:

1. ``POST /api/v1/snapshots/check`` — is this ``tree_hash`` already known?
2. ``POST /api/v1/snapshots`` — stream ``snapshots/<tree_hash>.tar.zst``
   (skipped entirely when step 1 says it exists).
3. ``POST /api/v1/snapshots/{tree_hash}/patch`` — optional ``git diff HEAD``.
"""

from __future__ import annotations

import logging
import os
import re
import tempfile
import time
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query, Request, status
from pydantic import BaseModel

from control_plane.store import InvalidObjectPath, StorageFull

logger = logging.getLogger("nsaas.api.snapshots")

router = APIRouter(prefix="/snapshots", tags=["snapshots"])

_HASH = re.compile(r"^[0-9a-f]{64}$")


class SnapshotCheckRequest(BaseModel):
    tree_hash: str
    sim_type: str | None = None


class SnapshotInfo(BaseModel):
    tree_hash: str
    repo_id: str
    sim_type: str
    stream_key: str
    origin_host: str
    origin_path: str
    git_branch: str | None = None
    git_commit: str | None = None
    object_path: str
    patch_path: str | None = None
    created_at: float


class SnapshotCheckResponse(BaseModel):
    exists: bool
    object_path: str
    snapshot: SnapshotInfo | None = None


def snapshot_object_path(tree_hash: str) -> str:
    return f"snapshots/{tree_hash}.tar.zst"


def _validate_hash(tree_hash: str) -> None:
    if not _HASH.match(tree_hash):
        raise HTTPException(status_code=400, detail="tree_hash must be 64 lowercase hex chars")


def _row_to_info(row: object) -> SnapshotInfo:
    r = row  # sqlite3.Row
    return SnapshotInfo(
        tree_hash=r["tree_hash"],  # type: ignore[index]
        repo_id=r["repo_id"],  # type: ignore[index]
        sim_type=r["sim_type"],  # type: ignore[index]
        stream_key=r["stream_key"],  # type: ignore[index]
        origin_host=r["origin_host"],  # type: ignore[index]
        origin_path=r["origin_path"],  # type: ignore[index]
        git_branch=r["git_branch"],  # type: ignore[index]
        git_commit=r["git_commit"],  # type: ignore[index]
        object_path=r["object_path"],  # type: ignore[index]
        patch_path=r["patch_path"],  # type: ignore[index]
        created_at=r["created_at"],  # type: ignore[index]
    )


@router.post("/check", response_model=SnapshotCheckResponse)
def check_snapshot(body: SnapshotCheckRequest, request: Request) -> SnapshotCheckResponse:
    _validate_hash(body.tree_hash)
    db = request.app.state.db
    row = db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (body.tree_hash,))
    object_path = snapshot_object_path(body.tree_hash)
    if row is None:
        return SnapshotCheckResponse(exists=False, object_path=object_path)
    return SnapshotCheckResponse(exists=True, object_path=object_path, snapshot=_row_to_info(row))


@router.post("", response_model=SnapshotInfo, status_code=status.HTTP_201_CREATED)
async def upload_snapshot(
    request: Request,
    tree_hash: str = Query(..., min_length=64, max_length=64),
    repo_id: str = Query(..., min_length=1, max_length=128),
    sim_type: str = Query(..., min_length=1, max_length=64),
    stream_key: str = Query(..., min_length=1, max_length=200),
    origin_host: str = Query(..., min_length=1, max_length=200),
    origin_path: str = Query(..., min_length=1, max_length=1024),
    git_branch: str | None = Query(default=None),
    git_commit: str | None = Query(default=None),
) -> SnapshotInfo:
    _validate_hash(tree_hash)
    db = request.app.state.db
    store = request.app.state.store
    object_path = snapshot_object_path(tree_hash)

    existing = db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (tree_hash,))
    if existing is not None:
        # Idempotent: another client won the race, keep the row.
        return _row_to_info(existing)

    try:
        store.require_space()
        target = store.resolve(object_path)
    except InvalidObjectPath as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    except StorageFull as exc:
        raise HTTPException(
            status_code=status.HTTP_507_INSUFFICIENT_STORAGE,
            detail=f"object store below floor ({exc.free_gb:.2f} GB free)",
        ) from None

    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(target.parent), prefix=".incoming-")
    tmp = Path(tmp_name)
    written = 0
    try:
        with os.fdopen(fd, "wb") as fh:
            async for chunk in request.stream():
                if chunk:
                    fh.write(chunk)
                    written += len(chunk)
        if written == 0:
            raise HTTPException(status_code=400, detail="empty snapshot body")
        os.replace(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise

    now = time.time()
    db.execute(
        """INSERT INTO snapshots (tree_hash, repo_id, sim_type, stream_key, origin_host,
               origin_path, git_branch, git_commit, object_path, patch_path, created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
        (
            tree_hash,
            repo_id,
            sim_type,
            stream_key,
            origin_host,
            origin_path,
            git_branch,
            git_commit,
            object_path,
            None,
            now,
        ),
    )
    logger.info("snapshot %s stored (%d bytes, stream=%s)", tree_hash[:12], written, stream_key)
    row = db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (tree_hash,))
    assert row is not None
    return _row_to_info(row)


@router.post("/{tree_hash}/patch", response_model=SnapshotInfo)
async def upload_patch(tree_hash: str, request: Request) -> SnapshotInfo:
    _validate_hash(tree_hash)
    db = request.app.state.db
    store = request.app.state.store
    row = db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (tree_hash,))
    if row is None:
        raise HTTPException(status_code=404, detail=f"unknown snapshot {tree_hash}")

    patch_path = f"snapshots/{tree_hash}.dirty.patch"
    payload = bytearray()
    async for chunk in request.stream():
        if chunk:
            payload.extend(chunk)
    if not payload:
        raise HTTPException(status_code=400, detail="empty patch body")
    store.put_bytes(patch_path, bytes(payload))

    db.execute("UPDATE snapshots SET patch_path=? WHERE tree_hash=?", (patch_path, tree_hash))
    row = db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (tree_hash,))
    assert row is not None
    return _row_to_info(row)
