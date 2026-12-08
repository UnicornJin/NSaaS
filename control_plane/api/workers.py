"""Worker-facing endpoints: registration, heartbeat, command poll, leases, events."""

from __future__ import annotations

import asyncio
import logging

from fastapi import APIRouter, HTTPException, Query, Request, status

from control_plane.models import (
    BuildEvent,
    Command,
    HeartbeatRequest,
    HeartbeatResponse,
    LeaseAck,
    LogChunk,
    NodeRegister,
    SlotEvent,
)
from control_plane.service import UnknownNode

logger = logging.getLogger("nsaas.api.workers")

router = APIRouter(prefix="/workers", tags=["workers"])

MAX_LONG_POLL_SEC = 25.0


@router.post("/register", status_code=status.HTTP_200_OK)
def register(reg: NodeRegister, request: Request) -> dict[str, object]:
    request.app.state.service.register(reg)
    return {"ok": True, "node_id": reg.node_id}


@router.post("/heartbeat", response_model=HeartbeatResponse)
def heartbeat(req: HeartbeatRequest, request: Request) -> HeartbeatResponse:
    try:
        return request.app.state.service.heartbeat(req)
    except UnknownNode:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="node not registered; call /api/v1/workers/register first",
        ) from None


@router.get("/{node_id}/commands")
async def poll_commands(
    node_id: str,
    request: Request,
    wait: float = Query(default=0.0, ge=0.0, le=MAX_LONG_POLL_SEC),
    limit: int = Query(default=16, ge=1, le=64),
) -> dict[str, list[dict[str, object]]]:
    """Long-poll for commands. Claims are atomic, so heartbeat and this endpoint
    can run concurrently without delivering a command twice."""
    service = request.app.state.service
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait
    while True:
        commands: list[Command] = service.claim_commands(node_id, limit)
        if commands:
            return {"commands": [c.model_dump() for c in commands]}
        if loop.time() >= deadline:
            return {"commands": []}
        await asyncio.sleep(0.2)


@router.post("/{node_id}/leases/{lease_id}/ack", response_model=LeaseAck)
def lease_ack(node_id: str, lease_id: str, ack: LeaseAck, request: Request) -> LeaseAck:
    ack = ack.model_copy(update={"lease_id": lease_id})
    return request.app.state.service.lease_ack(node_id, ack)


@router.post("/{node_id}/slots/{slot_id}/log_chunk")
def log_chunk(node_id: str, slot_id: str, chunk: LogChunk, request: Request) -> dict[str, object]:
    """Append a live log chunk (workers push up to 64 KiB every ~2s)."""
    logs = request.app.state.logs
    if not logs.safe_slot_id(slot_id):
        raise HTTPException(status_code=400, detail="invalid slot id")
    try:
        size = logs.append(slot_id, chunk.stream, chunk.data)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    return {"ok": True, "next_offset": size}


@router.post("/{node_id}/builds/{build_hash}/event")
def build_event(node_id: str, build_hash: str, event: BuildEvent, request: Request) -> dict[str, object]:
    """Worker reports the outcome of a RUN_BUILD (single-flight artifact build)."""
    event = event.model_copy(update={"build_hash": build_hash})
    request.app.state.service.build_event(node_id, event)
    return {"ok": True}


@router.post("/{node_id}/slots/{slot_id}/event")
def slot_event(node_id: str, slot_id: str, event: SlotEvent, request: Request) -> dict[str, object]:
    event = event.model_copy(update={"slot_id": slot_id})
    request.app.state.service.slot_event(node_id, event)
    return {"ok": True}
