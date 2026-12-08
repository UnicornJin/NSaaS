"""NSaaS Control Plane application factory.

Run with the factory entrypoint (Settings are read from the environment)::

    uvicorn control_plane.app:create_app --factory --host 0.0.0.0 --port 8080
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI
from fastapi.responses import FileResponse

from control_plane import __version__
from control_plane.api import client as client_api
from control_plane.api import objects as objects_api
from control_plane.api import snapshots as snapshots_api
from control_plane.api import workers as workers_api
from control_plane.api.deps import require_token
from control_plane.config import Settings
from control_plane.db import Database
from control_plane.logstore import LogStore, default_log_root
from control_plane.service import ClusterService
from control_plane.store import ObjectStore

logger = logging.getLogger("nsaas.app")
WEB_DIR = Path(__file__).resolve().parent / "web"


def _configure_logging() -> None:
    root = logging.getLogger()
    if root.handlers:
        return
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def create_app(settings: Settings | None = None) -> FastAPI:
    _configure_logging()
    settings = settings or Settings.from_env()
    if not settings.token and not settings.allow_insecure:
        raise RuntimeError(
            "NSAAS_TOKEN is not set. Export a strong static token before starting the "
            "control plane (or set NSAAS_ALLOW_INSECURE=1 for local throwaway testing)."
        )
    settings.ensure_dirs()

    db = Database(settings.db_path)
    db.initialize()
    db.reconcile_reservations()
    store = ObjectStore(settings.object_root, settings.store_floor_gb)
    logs = LogStore(default_log_root(settings.data_dir))
    service = ClusterService(db, store, settings)
    deployed_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    async def gc_loop(stop: asyncio.Event) -> None:
        from control_plane.gc import collect_garbage

        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=settings.gc_interval_sec)
                return
            except TimeoutError:
                pass
            try:
                stats = await asyncio.to_thread(
                    collect_garbage,
                    db,
                    store,
                    keep_days=settings.gc_keep_days,
                    floor_gb=settings.gc_floor_gb,
                    dry_run=False,
                )
                logger.info("scheduled gc: %s", stats.as_dict())
            except Exception:
                logger.exception("scheduled gc failed")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        stop = asyncio.Event()
        task = asyncio.create_task(service.run_loop(stop), name="nsaas-scheduler")
        gc_task = (
            asyncio.create_task(gc_loop(stop), name="nsaas-gc")
            if settings.gc_interval_sec > 0
            else None
        )
        logger.info("control plane up: data_dir=%s store=%s", settings.data_dir, settings.object_root)
        try:
            yield
        finally:
            stop.set()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(task, timeout=5.0)
            if gc_task is not None:
                gc_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await gc_task
            db.close()

    app = FastAPI(
        title="NSaaS Control Plane",
        version=__version__,
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.db = db
    app.state.store = store
    app.state.logs = logs
    app.state.service = service
    app.state.deployed_at = deployed_at

    @app.get("/", include_in_schema=False)
    def dashboard() -> FileResponse:
        """Read-only single-file dashboard (the page itself needs no auth)."""
        return FileResponse(WEB_DIR / "index.html", media_type="text/html")

    @app.get("/healthz", tags=["health"])
    def healthz() -> dict[str, object]:
        return {
            "status": "ok",
            "api_version": settings.api_version,
            "deployed_commit": settings.deployed_commit,
            "time": time.time(),
        }

    protected = {"dependencies": [Depends(require_token)]}
    app.include_router(workers_api.router, prefix="/api/v1", **protected)
    app.include_router(objects_api.router, prefix="/api/v1", **protected)
    app.include_router(snapshots_api.router, prefix="/api/v1", **protected)
    app.include_router(client_api.router, prefix="/api/v1", **protected)
    return app
