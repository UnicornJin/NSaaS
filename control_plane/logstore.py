"""Live slot log spool.

Workers stream log chunks while a slot runs; the Control Plane appends them to
``<data_dir>/slot_logs/<slot_id>/<stream>.log``. Once the slot finishes the
worker still uploads the final log object, which remains the fallback for
archived slots (see ``GET /api/v1/slots/{id}/logs``).
"""

from __future__ import annotations

import re
import threading
from pathlib import Path

_SLOT_ID = re.compile(r"^[A-Za-z0-9_-]{1,96}$")
STREAMS = ("stdout", "stderr")


class LogStore:
    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def _path(self, slot_id: str, stream: str) -> Path:
        if not _SLOT_ID.match(slot_id):
            raise ValueError(f"invalid slot id {slot_id!r}")
        if stream not in STREAMS:
            raise ValueError(f"invalid stream {stream!r}")
        path = (self.root / slot_id / f"{stream}.log").resolve()
        if not str(path).startswith(str(self.root.resolve())):
            raise ValueError("log path escapes the spool root")
        return path

    def append(self, slot_id: str, stream: str, data: str) -> int:
        path = self._path(slot_id, stream)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = data.encode("utf-8", errors="replace")
        with self._lock:
            with path.open("ab") as fh:
                fh.write(payload)
            return path.stat().st_size

    def size(self, slot_id: str, stream: str) -> int:
        try:
            return self._path(slot_id, stream).stat().st_size
        except (OSError, ValueError):
            return 0

    def read(self, slot_id: str, stream: str, offset: int = 0) -> tuple[str, int]:
        """Return ``(text_from_offset, new_size)``."""
        path = self._path(slot_id, stream)
        if not path.is_file():
            return "", 0
        size = path.stat().st_size
        offset = max(0, min(offset, size))
        with path.open("rb") as fh:
            fh.seek(offset)
            data = fh.read()
        return data.decode("utf-8", errors="replace"), size

    def has(self, slot_id: str, stream: str) -> bool:
        try:
            return self._path(slot_id, stream).is_file()
        except ValueError:
            return False

    def reset(self, slot_id: str, stream: str) -> None:
        try:
            self._path(slot_id, stream).unlink(missing_ok=True)
        except (OSError, ValueError):
            pass

    def spool_dir(self) -> Path:
        return self.root

    @staticmethod
    def safe_slot_id(slot_id: str) -> bool:
        return bool(_SLOT_ID.match(slot_id))


def default_log_root(data_dir: Path) -> Path:
    return Path(data_dir) / "slot_logs"


__all__ = ["STREAMS", "LogStore", "default_log_root"]
