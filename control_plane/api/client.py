"""Client/CLI-facing endpoints: cluster info, experiments, logs, downloads."""

from __future__ import annotations

import csv
import io
import json
import logging
import socket
import time
import zipfile
from typing import Any

from adapters.registry import UnknownSimulator
from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import FileResponse, PlainTextResponse, Response
from pydantic import BaseModel

from control_plane.models import (
    ClusterVersion,
    ExperimentInfo,
    ExperimentSubmitResponse,
    GroupInfo,
    NodeInfo,
    NodeStateRequest,
)
from control_plane.service import UnknownNode
from control_plane.spec import MOCK_TREE_HASH, SpecError, parse_spec

logger = logging.getLogger("nsaas.api.client")

router = APIRouter(tags=["cluster"])


class GcRequest(BaseModel):
    dry_run: bool = True
    keep_days: float | None = None
    floor_gb: float | None = None


class ExperimentSubmit(BaseModel):
    spec_yaml: str
    name: str | None = None
    tree_hash: str | None = None
    stream_key: str | None = None
    build_profile: str | None = None
    no_cache: bool = False


# ---------------------------------------------------------------------------
# cluster
# ---------------------------------------------------------------------------
@router.get("/cluster/version", response_model=ClusterVersion)
def cluster_version(request: Request) -> ClusterVersion:
    settings = request.app.state.settings
    return ClusterVersion(
        deployed_commit=settings.deployed_commit,
        deployed_at=request.app.state.deployed_at,
        api_version=settings.api_version,
    )


@router.get("/cluster/worker-binary")
def worker_binary(
    request: Request,
    os_name: str = Query(alias="os", pattern="^(linux|darwin)$"),
    arch: str = Query(pattern="^(amd64|arm64)$"),
) -> FileResponse:
    """Serve the latest cross-compiled worker so `nsaas join` needs no Go."""
    store = request.app.state.store
    path = f"binaries/nsaas-worker-{os_name}-{arch}"
    if not store.exists(path):
        raise HTTPException(
            status_code=404,
            detail=f"no worker binary for {os_name}/{arch}; run `nsaas cluster deploy` first",
        )
    return FileResponse(
        store.resolve(path),
        media_type="application/octet-stream",
        filename=f"nsaas-worker-{os_name}-{arch}",
    )


@router.get("/cluster/worker-binaries")
def worker_binaries(request: Request) -> list[dict[str, Any]]:
    """Which (os, arch) worker binaries are already published for `nsaas join`."""
    store = request.app.state.store
    out: list[dict[str, Any]] = []
    for os_name in ("linux", "darwin"):
        for arch in ("amd64", "arm64"):
            path = f"binaries/nsaas-worker-{os_name}-{arch}"
            if store.exists(path):
                out.append(
                    {
                        "os": os_name,
                        "arch": arch,
                        "bytes": store.size(path),
                        "path": path,
                    }
                )
    return out


@router.get("/cluster/nodes", response_model=list[NodeInfo])
def cluster_nodes(request: Request) -> list[NodeInfo]:
    db = request.app.state.db
    now = time.time()
    out: list[NodeInfo] = []
    for row in db.list_nodes():
        node = db.node_dict(row)
        out.append(
            NodeInfo(
                **node,
                seconds_since_heartbeat=round(max(0.0, now - float(node["last_heartbeat"])), 1),
            )
        )
    return out


@router.post("/cluster/nodes/{node_id}/state", response_model=NodeInfo)
def set_node_state(node_id: str, body: NodeStateRequest, request: Request) -> NodeInfo:
    service = request.app.state.service
    db = request.app.state.db
    try:
        service.set_node_state(node_id, body.state)
    except UnknownNode:
        raise HTTPException(status_code=404, detail=f"unknown node {node_id}") from None
    row = db.get_node(node_id)
    assert row is not None
    node = db.node_dict(row)
    return NodeInfo(
        **node,
        seconds_since_heartbeat=round(max(0.0, time.time() - float(node["last_heartbeat"])), 1),
    )


@router.post("/cluster/gc")
def run_gc(body: GcRequest, request: Request) -> dict[str, Any]:
    """LRU storage GC. Live experiments are hard-protected (never deleted)."""
    from control_plane.gc import collect_garbage

    settings = request.app.state.settings
    stats = collect_garbage(
        request.app.state.db,
        request.app.state.store,
        keep_days=body.keep_days if body.keep_days is not None else settings.gc_keep_days,
        floor_gb=body.floor_gb if body.floor_gb is not None else settings.gc_floor_gb,
        dry_run=body.dry_run,
    )
    logger.info("gc(dry_run=%s): %s", body.dry_run, stats.as_dict())
    return stats.as_dict()


# ---------------------------------------------------------------------------
# experiments
# ---------------------------------------------------------------------------
@router.post("/experiments", response_model=ExperimentSubmitResponse, status_code=status.HTTP_201_CREATED)
def submit_experiment(body: ExperimentSubmit, request: Request) -> ExperimentSubmitResponse:
    db = request.app.state.db
    service = request.app.state.service
    try:
        spec = parse_spec(body.spec_yaml)
        tree_hash = body.tree_hash or (MOCK_TREE_HASH if spec.sim_type == "mock" else None)
        if tree_hash is None:
            raise SpecError(
                f"{spec.sim_type} experiments need a source snapshot: pass tree_hash from "
                "`POST /api/v1/snapshots`"
            )
        if spec.sim_type != "mock" and db.query_one(
            "SELECT 1 FROM snapshots WHERE tree_hash=?", (tree_hash,)
        ) is None:
            raise SpecError(f"unknown snapshot {tree_hash[:12]}; upload it first")
        exp_id, count, cached = service.submit_experiment(
            spec=spec,
            raw_yaml=body.spec_yaml,
            tree_hash=tree_hash,
            stream_key=body.stream_key or spec.stream_key,
            build_profile=body.build_profile or spec.build_profile,
            name=body.name or spec.name,
            created_by_host=request.headers.get("x-nsaas-origin-host") or _client_host(request),
            no_cache=body.no_cache,
        )
    except (SpecError, UnknownSimulator, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    return ExperimentSubmitResponse(
        exp_id=exp_id, group_count=count, groups_pending=count - cached
    )


@router.get("/experiments")
def list_experiments(request: Request, limit: int = Query(default=100, ge=1, le=1000)) -> list[dict[str, Any]]:
    """Recent experiments (dashboard / CLI listing)."""
    db = request.app.state.db
    rows = db.query(
        "SELECT * FROM experiments ORDER BY created_at DESC LIMIT ?", (limit,)
    )
    out: list[dict[str, Any]] = []
    for row in rows:
        snapshot = db.query_one(
            "SELECT origin_host, git_commit FROM snapshots WHERE tree_hash=?", (row["tree_hash"],)
        )
        out.append(
            {
                "exp_id": row["exp_id"],
                "name": row["name"],
                "sim_type": row["sim_type"],
                "stream_key": row["stream_key"],
                "tree_hash": row["tree_hash"],
                "status": row["status"],
                "created_at": row["created_at"],
                "finished_at": row["finished_at"],
                "created_by_host": row["created_by_host"],
                "origin_host": (snapshot["origin_host"] if snapshot is not None else row["created_by_host"]),
                "git_commit": (snapshot["git_commit"] if snapshot is not None else None),
                "counts": db.count_groups(str(row["exp_id"])),
            }
        )
    return out


@router.get("/experiments/{exp_id}", response_model=ExperimentInfo)
def get_experiment(exp_id: str, request: Request) -> ExperimentInfo:
    db = request.app.state.db
    row = db.get_experiment(exp_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"unknown experiment {exp_id}")
    groups = [
        GroupInfo(**db.group_dict(g)) for g in db.groups_for_experiment(exp_id)
    ]
    counts = db.count_groups(exp_id)
    return ExperimentInfo(
        exp_id=row["exp_id"],
        name=row["name"],
        sim_type=row["sim_type"],
        stream_key=row["stream_key"],
        build_profile=row["build_profile"],
        status=row["status"],
        created_by_host=row["created_by_host"],
        created_at=row["created_at"],
        finished_at=row["finished_at"],
        counts=counts,
        groups=groups,
    )


@router.post("/experiments/{exp_id}/cancel")
def cancel_experiment(exp_id: str, request: Request) -> dict[str, Any]:
    service = request.app.state.service
    try:
        cancelled = service.cancel_experiment(exp_id)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"unknown experiment {exp_id}") from None
    return {"exp_id": exp_id, "cancelled_groups": cancelled}


@router.get("/slots/{slot_id}/logs")
def slot_logs(
    slot_id: str,
    request: Request,
    stream: str = Query(default="stdout", pattern="^(stdout|stderr)$"),
    offset: int | None = Query(default=None, ge=0),
    tail: int = Query(default=500, ge=0, le=100000),
):
    """Slot logs.

    * without ``offset``: plain text (optionally tailed) — the classic form;
    * with ``offset``: JSON ``{offset, next_offset, data, status}`` used by
      ``nsaas logs -f`` to stream incrementally while the slot runs.
    """
    db = request.app.state.db
    store = request.app.state.store
    logs = request.app.state.logs
    slot = db.get_slot(slot_id)
    status = slot["status"] if slot is not None else "UNKNOWN"

    def archived() -> str:
        candidates: list[str] = []
        if slot is not None and slot["log_path"]:
            stored = str(slot["log_path"])
            if stored.endswith("stdout.log") and stream != "stdout":
                stored = stored[: -len("stdout.log")] + f"{stream}.log"
            candidates.append(stored)
        candidates.append(f"logs/{slot_id}/{stream}.log")
        for path in candidates:
            if store.exists(path):
                with store.open_read(path) as fh:
                    return fh.read().decode("utf-8", errors="replace")
        return ""

    if offset is not None:
        if logs.has(slot_id, stream) or logs.size(slot_id, stream) > 0:
            data, size = logs.read(slot_id, stream, offset)
        else:
            whole = archived()
            size = len(whole.encode("utf-8"))
            data = whole.encode("utf-8")[offset:].decode("utf-8", errors="replace")
        return {
            "slot_id": slot_id,
            "stream": stream,
            "status": status,
            "offset": offset,
            "next_offset": max(size, offset + len(data.encode("utf-8"))),
            "data": data,
        }

    data = ""
    if logs.has(slot_id, stream):
        data, _ = logs.read(slot_id, stream, 0)
    if not data:
        data = archived()
    if not data:
        raise HTTPException(status_code=404, detail=f"no {stream} log recorded for slot {slot_id}")
    if tail and len(data.splitlines()) > tail:
        data = "\n".join(data.splitlines()[-tail:]) + "\n"
    return PlainTextResponse(data)


@router.get("/builds/{build_hash}")
def build_info(build_hash: str, request: Request) -> dict[str, Any]:
    artifact = request.app.state.db.get_artifact(build_hash)
    if artifact is None:
        raise HTTPException(status_code=404, detail=f"unknown build {build_hash}")
    return {
        "build_hash": artifact["build_hash"],
        "status": artifact["status"],
        "env_sig": artifact["env_sig"],
        "builder_node_id": artifact["builder_node_id"],
        "object_path": artifact["object_path"],
        "build_log_path": artifact["build_log_path"],
        "created_at": artifact["created_at"],
        "updated_at": artifact["updated_at"],
    }


@router.get("/builds/{build_hash}/log")
def build_log(build_hash: str, request: Request) -> PlainTextResponse:
    """Compile log of a builder_distribute artifact (per builder node)."""
    db = request.app.state.db
    store = request.app.state.store
    artifact = db.get_artifact(build_hash)
    if artifact is None:
        raise HTTPException(status_code=404, detail=f"unknown build {build_hash}")
    path = artifact["build_log_path"]
    if not path or not store.exists(str(path)):
        raise HTTPException(status_code=404, detail="no build log recorded")
    with store.open_read(str(path)) as fh:
        return PlainTextResponse(fh.read().decode("utf-8", errors="replace"))


@router.get("/experiments/{exp_id}/download")
def download_experiment(exp_id: str, request: Request) -> Response:
    db = request.app.state.db
    store = request.app.state.store
    row = db.get_experiment(exp_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"unknown experiment {exp_id}")

    groups = db.groups_for_experiment(exp_id)
    snapshot = db.query_one("SELECT * FROM snapshots WHERE tree_hash=?", (row["tree_hash"],))
    experiment_meta = {
        "exp_id": exp_id,
        "name": row["name"],
        "sim_type": row["sim_type"],
        "tree_hash": row["tree_hash"],
        "stream_key": row["stream_key"],
        "build_profile": row["build_profile"],
        "git_commit": snapshot["git_commit"] if snapshot is not None else None,
        "git_branch": snapshot["git_branch"] if snapshot is not None else None,
        "origin_host": snapshot["origin_host"] if snapshot is not None else row["created_by_host"],
        "origin_path": snapshot["origin_path"] if snapshot is not None else None,
        "created_by_host": row["created_by_host"],
    }
    summary: dict[str, Any] = {
        **experiment_meta,
        "status": row["status"],
        "created_at": row["created_at"],
        "finished_at": row["finished_at"],
        "counts": db.count_groups(exp_id),
        "experiment": experiment_meta,
        "groups": [],
    }
    rows: list[dict[str, Any]] = []
    archives: list[tuple[str, str]] = []

    for group in groups:
        source = _resolve_source(db, group)
        gd = db.group_dict(source if source is not None else group)
        gd_status = group["status"]
        metrics = gd.get("metrics") or {}
        summary["groups"].append(
            {
                "group_id": group["group_id"],
                "run_hash": gd["run_hash"],
                "params": gd["params"],
                "seed": gd["seed"],
                "status": gd_status,
                "cached_from_id": group["cached_from_id"],
                "retry_count": gd["retry_count"],
                "metrics": metrics,
                "slots": [
                    {
                        "slot_id": s["slot_id"],
                        "rank": s["rank"],
                        "node_id": s["node_id"],
                        "status": s["status"],
                        "exit_code": s["exit_code"],
                    }
                    for s in gd["slots"]
                ],
            }
        )
        for slot in gd["slots"]:
            per_slot = (metrics.get("slots") or {}).get(str(slot["rank"]), {})
            rows.append(
                {
                    "exp_id": exp_id,
                    "group_id": group["group_id"],
                    "group_status": gd_status,
                    "cached_from_id": group["cached_from_id"],
                    "seed": gd["seed"],
                    "tree_hash": experiment_meta["tree_hash"],
                    "stream_key": experiment_meta["stream_key"],
                    "git_commit": experiment_meta["git_commit"],
                    "origin_host": experiment_meta["origin_host"],
                    "cores_per_slot": gd["cores_per_slot"],
                    "mem_mb_per_slot": gd["mem_mb_per_slot"],
                    "slot_id": slot["slot_id"],
                    "rank": slot["rank"],
                    "node_id": slot["node_id"],
                    "status": slot["status"],
                    "exit_code": slot["exit_code"],
                    "tag": gd["params"].get("tag"),
                    "sleep_sec": gd["params"].get("sleep_sec"),
                    "duration_sec": per_slot.get("duration_sec"),
                    "ok": per_slot.get("ok"),
                }
            )
            if slot.get("result_path") and store.exists(slot["result_path"]):
                archives.append((slot["result_path"], f"slots/{slot['slot_id']}/result.tar.zst"))
            if slot.get("log_path") and store.exists(slot["log_path"]):
                archives.append((slot["log_path"], f"slots/{slot['slot_id']}/stdout.log"))

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("summary.json", json.dumps(summary, indent=2, sort_keys=True))
        csv_buf = io.StringIO()
        if rows:
            writer = csv.DictWriter(csv_buf, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)
        zf.writestr("metrics.csv", csv_buf.getvalue())
        for object_path, arcname in archives:
            with store.open_read(object_path) as fh:
                zf.writestr(arcname, fh.read())

    return Response(
        content=buf.getvalue(),
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{exp_id}.zip"'},
    )


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _resolve_source(db: Any, group: Any, _depth: int = 0) -> Any:
    """Follow ``cached_from_id`` to the group that actually produced results."""
    if _depth > 8:
        return None
    cached_from = group["cached_from_id"]
    if not cached_from:
        return group
    parent = db.get_group(cached_from)
    if parent is None:
        return None
    return _resolve_source(db, parent, _depth + 1)


def _rand_suffix() -> str:
    import uuid

    return uuid.uuid4().hex[:12]


def _client_host(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    host = request.client.host if request.client else "unknown"
    try:
        return socket.gethostbyaddr(host)[0]
    except (OSError, socket.herror):
        return host
