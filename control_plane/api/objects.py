"""Streamed object store endpoints (``.tar.zst`` snapshots, results, logs)."""

from __future__ import annotations

import logging
import os
import tempfile
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request, status
from fastapi.responses import FileResponse

from control_plane.store import InvalidObjectPath, StorageFull

logger = logging.getLogger("nsaas.api.objects")

router = APIRouter(prefix="/objects", tags=["objects"])


@router.put("/{object_path:path}")
async def put_object(object_path: str, request: Request) -> dict[str, object]:
    store = request.app.state.store
    try:
        store.require_space()
        target = store.resolve(object_path)
    except InvalidObjectPath as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None
    except StorageFull as exc:
        raise HTTPException(
            status_code=status.HTTP_507_INSUFFICIENT_STORAGE,
            detail=f"object store below floor ({exc.free_gb:.2f} GB free, floor {exc.floor_gb:.0f} GB)",
        ) from None

    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(target.parent), prefix=".incoming-")
    tmp = Path(tmp_name)
    written = 0
    try:
        with os.fdopen(fd, "wb") as fh:
            async for chunk in request.stream():
                if not chunk:
                    continue
                fh.write(chunk)
                written += len(chunk)
        os.replace(tmp, target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    logger.info("stored object %s (%d bytes)", object_path, written)
    return {"path": object_path, "bytes": written}


@router.get("/{object_path:path}")
def get_object(object_path: str, request: Request) -> FileResponse:
    store = request.app.state.store
    try:
        target = store.resolve(object_path)
    except InvalidObjectPath as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None
    if not target.is_file():
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="object not found")
    media_type = "application/zstd" if object_path.endswith(".zst") else "application/octet-stream"
    return FileResponse(target, media_type=media_type, filename=Path(object_path).name)
