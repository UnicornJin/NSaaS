"""Runtime settings for the NSaaS control plane.

Configuration comes from environment variables, optionally seeded by a YAML
file (``NSAAS_CONFIG``). Every path defaults under ``~/.local/nsaas`` because
every node in this cluster has a single root filesystem and no scratch volume.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_FLOOR_GB = 50.0


def _default_home() -> Path:
    return Path(os.environ.get("NSAAS_HOME", Path.home() / ".local" / "nsaas"))


@dataclass(slots=True)
class Settings:
    data_dir: Path = field(default_factory=_default_home)
    store_dir: Path | None = None
    token: str = ""
    store_floor_gb: float = DEFAULT_FLOOR_GB
    heartbeat_timeout: float = 20.0
    lease_ttl: float = 30.0
    scheduler_interval: float = 1.0
    api_version: str = "1"
    deployed_commit: str = "unknown"
    allow_insecure: bool = False
    gc_keep_days: float = 14.0
    gc_floor_gb: float = 80.0
    gc_interval_sec: float = 21600.0

    def __post_init__(self) -> None:
        self.data_dir = Path(self.data_dir).expanduser()
        if self.store_dir is None:
            self.store_dir = self.data_dir / "store"
        self.store_dir = Path(self.store_dir).expanduser()

    @property
    def db_path(self) -> Path:
        return self.data_dir / "nsaas.db"

    @property
    def object_root(self) -> Path:
        assert self.store_dir is not None
        return self.store_dir

    def ensure_dirs(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.object_root.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls) -> Settings:
        file_cfg: dict[str, Any] = {}
        cfg_path = os.environ.get("NSAAS_CONFIG")
        if cfg_path and Path(cfg_path).expanduser().is_file():
            with Path(cfg_path).expanduser().open("r", encoding="utf-8") as fh:
                file_cfg = yaml.safe_load(fh) or {}
            if not isinstance(file_cfg, dict):
                raise ValueError(f"{cfg_path}: expected a YAML mapping")

        def pick(env: str, key: str, default: Any) -> Any:
            raw = os.environ.get(env)
            if raw is not None:
                return raw
            return file_cfg.get(key, default)

        data_dir = pick("NSAAS_DATA_DIR", "data_dir", None)
        settings = cls(
            data_dir=Path(data_dir).expanduser() if data_dir else _default_home(),
            store_dir=(
                Path(pick("NSAAS_STORE_DIR", "store_dir", "")).expanduser()
                if pick("NSAAS_STORE_DIR", "store_dir", "")
                else None
            ),
            token=str(pick("NSAAS_TOKEN", "token", "") or ""),
            store_floor_gb=float(pick("NSAAS_STORE_FLOOR_GB", "store_floor_gb", DEFAULT_FLOOR_GB)),
            heartbeat_timeout=float(pick("NSAAS_HEARTBEAT_TIMEOUT", "heartbeat_timeout", 20.0)),
            lease_ttl=float(pick("NSAAS_LEASE_TTL", "lease_ttl", 30.0)),
            scheduler_interval=float(pick("NSAAS_SCHEDULER_INTERVAL", "scheduler_interval", 1.0)),
            deployed_commit=str(pick("NSAAS_DEPLOYED_COMMIT", "deployed_commit", "unknown")),
            allow_insecure=str(pick("NSAAS_ALLOW_INSECURE", "allow_insecure", "0")) in {"1", "true", "yes"},
            gc_keep_days=float(pick("NSAAS_GC_KEEP_DAYS", "gc_keep_days", 14.0)),
            gc_floor_gb=float(pick("NSAAS_GC_FLOOR_GB", "gc_floor_gb", 80.0)),
            gc_interval_sec=float(pick("NSAAS_GC_INTERVAL_SEC", "gc_interval_sec", 21600.0)),
        )
        return settings
