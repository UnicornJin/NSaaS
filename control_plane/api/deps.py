"""FastAPI dependencies: static bearer auth and service accessors."""

from __future__ import annotations

import secrets

from fastapi import Header, HTTPException, Request, status

from control_plane.service import ClusterService


def require_token(
    request: Request,
    authorization: str | None = Header(default=None),
) -> None:
    settings = request.app.state.settings
    if settings.allow_insecure and not settings.token:
        return
    expected = settings.token
    if not expected:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="control plane has no NSAAS_TOKEN configured",
        )
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    provided = authorization[7:].strip()
    if not secrets.compare_digest(provided, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )


def get_service(request: Request) -> ClusterService:
    service: ClusterService = request.app.state.service
    return service
