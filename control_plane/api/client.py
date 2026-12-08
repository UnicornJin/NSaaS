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

from adapters.registry import UnknownSimulator, get_adapter
from fastapi import APIRouter, HTTPException, Query, Request, status
from fastapi.responses import PlainTextResponse, Response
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
from control_plane.spec import (
    SpecError,
    compute_run_hash,
    expand_params,
    parse_spec,
    validate_params,
)

logger = logging.getLogger("nsaas.api.client")

router = APIRouter(tags=["cluster"])


class ExperimentSubmit(BaseModel):
    spec_yaml: str
    name: str | None = None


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


# ---------------------------------------------------------------------------
# experiments
# ---------------------------------------------------------------------------
@router.post("/experiments", response_model=ExperimentSubmitResponse, status_code=status.HTTP_201_CREATED)
def submit_experiment(body: ExperimentSubmit, request: Request) -> ExperimentSubmitResponse:
    db = request.app.state.db

    try:
        spec = parse_spec(body.spec_yaml)
        combos = expand_params(spec)
        for params in combos:
            validate_params(spec.sim_type, params)
    except (SpecError, UnknownSimulator, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    if not combos:
        raise HTTPException(status_code=400, detail="experiment expands to zero tasks")

    now = time.time()
    exp_id = f"exp_{int(now)}_{_rand_suffix()}"
    name = body.name or spec.name
    db.create_experiment(
        exp_id=exp_id,
        name=name,
        sim_type=spec.sim_type,
        tree_hash=spec.tree_hash,
        stream_key=spec.stream_key,
        build_profile=spec.build_profile,
        spec_yaml=body.spec_yaml,
        created_by_host=request.headers.get("x-nsaas-origin-host") or _client_host(request),
        now=now,
    )

    adapter = get_adapter(spec.sim_type)
    for params in combos:
        resources = adapter.plan_resources(params)
        group_id = f"grp_{_rand_suffix()}"
        db.create_group(
            group_id=group_id,
            exp_id=exp_id,
            run_hash=compute_run_hash(spec.sim_type, spec.tree_hash, spec.build_profile, params, spec.seed),
            params=params,
            seed=spec.seed,
            gang_size=resources.gang_size,
            cores_per_slot=resources.cores_per_slot,
            mem_mb_per_slot=resources.mem_mb_per_slot,
            required_fabric=resources.required_fabric,
            required_os=resources.required_os,
            now=now,
        )
    logger.info("experiment %s submitted with %d groups", exp_id, len(combos))
    return ExperimentSubmitResponse(exp_id=exp_id, group_count=len(combos), groups_pending=len(combos))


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


@router.get("/slots/{slot_id}/logs", response_class=PlainTextResponse)
def slot_logs(
    slot_id: str,
    request: Request,
    stream: str = Query(default="stdout", pattern="^(stdout|stderr)$"),
    tail: int = Query(default=500, ge=0, le=100000),
) -> PlainTextResponse:
    db = request.app.state.db
    store = request.app.state.store
    slot = db.get_slot(slot_id)

    candidates: list[str] = []
    if slot is not None and slot["log_path"]:
        stored = str(slot["log_path"])
        if stored.endswith("stdout.log") and stream != "stdout":
            stored = stored[: -len("stdout.log")] + f"{stream}.log"
        candidates.append(stored)
    candidates.append(f"logs/{slot_id}/{stream}.log")

    for path in candidates:
        if store.exists(path):
            data = store.open_read(path).read().decode("utf-8", errors="replace")
            if tail and len(data.splitlines()) > tail:
                data = "\n".join(data.splitlines()[-tail:]) + "\n"
            return PlainTextResponse(data)
    raise HTTPException(status_code=404, detail=f"no {stream} log recorded for slot {slot_id}")


@router.get("/experiments/{exp_id}/download")
def download_experiment(exp_id: str, request: Request) -> Response:
    db = request.app.state.db
    store = request.app.state.store
    row = db.get_experiment(exp_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"unknown experiment {exp_id}")

    groups = db.groups_for_experiment(exp_id)
    summary: dict[str, Any] = {
        "exp_id": exp_id,
        "name": row["name"],
        "sim_type": row["sim_type"],
        "status": row["status"],
        "created_at": row["created_at"],
        "finished_at": row["finished_at"],
        "counts": db.count_groups(exp_id),
        "groups": [],
    }
    rows: list[dict[str, Any]] = []
    archives: list[tuple[str, str]] = []

    for group in groups:
        gd = db.group_dict(group)
        metrics = gd.get("metrics") or {}
        summary["groups"].append(
            {
                "group_id": gd["group_id"],
                "run_hash": gd["run_hash"],
                "params": gd["params"],
                "status": gd["status"],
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
                    "group_id": gd["group_id"],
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
