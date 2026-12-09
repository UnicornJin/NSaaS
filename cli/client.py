"""Thin HTTP client used by the ``nsaas`` CLI."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import yaml

CONFIG_PATH = Path("~/.nsaas/config.yaml").expanduser()


class ApiError(RuntimeError):
    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(f"HTTP {status_code}: {detail}")
        self.status_code = status_code
        self.detail = detail


@dataclass(slots=True)
class Config:
    control_url: str
    token: str
    node_id: str | None = None

    @classmethod
    def load(cls, path: Path | None = None) -> Config:
        path = path or CONFIG_PATH
        data: dict[str, Any] = {}
        if path.is_file():
            with path.open("r", encoding="utf-8") as fh:
                loaded = yaml.safe_load(fh) or {}
            if isinstance(loaded, dict):
                data = loaded
        control_url = os.environ.get("NSAAS_CONTROL_URL") or data.get("control_url") or "http://127.0.0.1:8080"
        token = os.environ.get("NSAAS_TOKEN") or data.get("token") or ""
        node_id = os.environ.get("NSAAS_NODE_ID") or data.get("node_id")
        return cls(control_url=str(control_url).rstrip("/"), token=str(token), node_id=node_id)


class Api:
    def __init__(self, config: Config | None = None, timeout: float = 60.0) -> None:
        self.config = config or Config.load()
        self._client = httpx.Client(
            base_url=self.config.control_url,
            headers={"Authorization": f"Bearer {self.config.token}"},
            timeout=timeout,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> Api:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- plumbing ----------------------------------------------------------
    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        try:
            response = self._client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise ApiError(0, f"cannot reach {self.config.control_url}: {exc}") from exc
        if response.status_code >= 400:
            detail = response.text
            try:
                payload = response.json()
                detail = payload.get("detail", detail)
            except ValueError:
                pass
            raise ApiError(response.status_code, str(detail))
        return response

    def get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        return self._request("GET", path, params=params).json()

    def post_json(self, path: str, payload: dict[str, Any] | None = None) -> Any:
        return self._request("POST", path, json=payload or {}).json()

    def get_bytes(self, path: str) -> bytes:
        return self._request("GET", path).content

    # -- endpoints ---------------------------------------------------------
    def healthz(self) -> dict[str, Any]:
        return self.get_json("/healthz")

    def version(self) -> dict[str, Any]:
        return self.get_json("/api/v1/cluster/version")

    def nodes(self) -> list[dict[str, Any]]:
        return self.get_json("/api/v1/cluster/nodes")

    def set_node_state(self, node_id: str, state: str) -> dict[str, Any]:
        return self.post_json(f"/api/v1/cluster/nodes/{node_id}/state", {"state": state})

    def submit(
        self,
        spec_yaml: str,
        name: str | None = None,
        *,
        tree_hash: str | None = None,
        stream_key: str | None = None,
        no_cache: bool = False,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/experiments",
            json={
                "spec_yaml": spec_yaml,
                "name": name,
                "tree_hash": tree_hash,
                "stream_key": stream_key,
                "no_cache": no_cache,
            },
            headers={"x-nsaas-origin-host": os.uname().nodename},
        ).json()

    # -- snapshots ---------------------------------------------------------
    def check_snapshot(self, tree_hash: str) -> dict[str, Any]:
        return self.post_json("/api/v1/snapshots/check", {"tree_hash": tree_hash})

    def upload_snapshot(self, archive: Path, metadata: dict[str, str]) -> dict[str, Any]:
        with archive.open("rb") as fh:
            response = self._request(
                "POST",
                "/api/v1/snapshots",
                params=metadata,
                content=fh,
                headers={"Content-Type": "application/zstd"},
                timeout=600.0,
            )
        return response.json()

    def upload_patch(self, tree_hash: str, patch: bytes) -> dict[str, Any]:
        return self._request(
            "POST", f"/api/v1/snapshots/{tree_hash}/patch", content=patch
        ).json()

    def experiments(self, limit: int = 20) -> list[dict[str, Any]]:
        return self.get_json("/api/v1/experiments", params={"limit": max(1, limit)})

    def worker_binaries(self) -> list[dict[str, Any]]:
        return self.get_json("/api/v1/cluster/worker-binaries")

    def experiment(self, exp_id: str) -> dict[str, Any]:
        return self.get_json(f"/api/v1/experiments/{exp_id}")

    def cancel(self, exp_id: str) -> dict[str, Any]:
        return self.post_json(f"/api/v1/experiments/{exp_id}/cancel")

    def logs(self, slot_id: str, stream: str = "stdout", tail: int = 500) -> str:
        response = self._request(
            "GET", f"/api/v1/slots/{slot_id}/logs", params={"stream": stream, "tail": tail}
        )
        return response.text

    def put_object(self, object_path: str, file_path: Path) -> dict[str, Any]:
        with file_path.open("rb") as fh:
            response = self._request(
                "PUT",
                f"/api/v1/objects/{object_path}",
                content=fh,
                headers={"Content-Type": "application/octet-stream"},
                timeout=600.0,
            )
        return response.json()

    def gc(self, dry_run: bool, keep_days: float | None = None, floor_gb: float | None = None) -> dict[str, Any]:
        return self.post_json(
            "/api/v1/cluster/gc",
            {"dry_run": dry_run, "keep_days": keep_days, "floor_gb": floor_gb},
        )

    def log_chunk(self, slot_id: str, stream: str, offset: int) -> dict[str, Any]:
        return self.get_json(
            f"/api/v1/slots/{slot_id}/logs", params={"stream": stream, "offset": offset}
        )

    def build_info(self, build_hash: str) -> dict[str, Any]:
        return self.get_json(f"/api/v1/builds/{build_hash}")

    def build_log(self, build_hash: str) -> str:
        return self._request("GET", f"/api/v1/builds/{build_hash}/log").text

    def download(self, exp_id: str) -> bytes:
        return self.get_bytes(f"/api/v1/experiments/{exp_id}/download")
