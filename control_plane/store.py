"""Content-addressed local Object Store with a free-space floor.

Layout (relative to the store root, which defaults to ``~/.local/nsaas/store``)::

    snapshots/src_<tree_hash>.tar.zst
    artifacts/artifact_<build_hash>.tar.zst
    results/<slot_id>/result_<slot_id>.tar.zst
    logs/<slot_id>/stdout.log

Writes are atomic (temp file + ``os.replace``) and are refused with
``StorageFull`` once free space drops below the configured floor.
"""

from __future__ import annotations

import os
import shutil
import tarfile
import tempfile
from pathlib import Path, PurePosixPath
from typing import BinaryIO

import zstandard


class StorageFull(RuntimeError):
    """Raised when the store cannot accept a write without breaching the floor."""

    def __init__(self, free_gb: float, floor_gb: float) -> None:
        super().__init__(f"object store below floor: {free_gb:.2f} GB free < {floor_gb:.2f} GB floor")
        self.free_gb = free_gb
        self.floor_gb = floor_gb


class InvalidObjectPath(ValueError):
    """Raised for path traversal or absolute paths."""


class ObjectStore:
    def __init__(self, root: Path, floor_gb: float = 50.0) -> None:
        self.root = Path(root).expanduser()
        self.floor_gb = float(floor_gb)
        self.root.mkdir(parents=True, exist_ok=True)

    # -- space -------------------------------------------------------------
    def free_gb(self) -> float:
        usage = shutil.disk_usage(self.root)
        return usage.free / (1024**3)

    def require_space(self) -> None:
        free = self.free_gb()
        if free < self.floor_gb:
            raise StorageFull(free, self.floor_gb)

    # -- paths -------------------------------------------------------------
    def resolve(self, object_path: str) -> Path:
        if not object_path or object_path.startswith("/"):
            raise InvalidObjectPath(f"invalid object path: {object_path!r}")
        pure = PurePosixPath(object_path)
        if any(part in {"..", ""} for part in pure.parts) or pure.is_absolute():
            raise InvalidObjectPath(f"invalid object path: {object_path!r}")
        target = (self.root / pure).resolve()
        root = self.root.resolve()
        if not str(target).startswith(str(root) + os.sep):
            raise InvalidObjectPath(f"path escapes store root: {object_path!r}")
        return target

    def exists(self, object_path: str) -> bool:
        return self.resolve(object_path).is_file()

    def size(self, object_path: str) -> int:
        return self.resolve(object_path).stat().st_size

    # -- write -------------------------------------------------------------
    def put_stream(self, object_path: str, src: BinaryIO, *, check_floor: bool = True) -> int:
        if check_floor:
            self.require_space()
        target = self.resolve(object_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=str(target.parent), prefix=".incoming-")
        tmp = Path(tmp_name)
        written = 0
        try:
            with os.fdopen(fd, "wb") as out:
                while True:
                    chunk = src.read(1024 * 256)
                    if not chunk:
                        break
                    out.write(chunk)
                    written += len(chunk)
            os.replace(tmp, target)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return written

    def put_bytes(self, object_path: str, data: bytes, *, check_floor: bool = True) -> int:
        from io import BytesIO

        return self.put_stream(object_path, BytesIO(data), check_floor=check_floor)

    def open_read(self, object_path: str) -> BinaryIO:
        return self.resolve(object_path).open("rb")

    # -- tar.zst helpers ---------------------------------------------------
    def extract_tar_zst(self, object_path: str, dest: Path) -> None:
        """Decompress a ``.tar.zst`` object into ``dest`` (path-safe)."""
        dest.mkdir(parents=True, exist_ok=True)
        with self.open_read(object_path) as raw:
            dctx = zstandard.ZstdDecompressor()
            with dctx.stream_reader(raw) as reader:
                with tarfile.open(fileobj=reader, mode="r|") as tar:
                    _safe_extract(tar, dest)

    def read_member(self, object_path: str, member: str) -> bytes | None:
        """Return one member of a ``.tar.zst`` object, or ``None`` if absent."""
        with self.open_read(object_path) as raw:
            dctx = zstandard.ZstdDecompressor()
            with dctx.stream_reader(raw) as reader:
                with tarfile.open(fileobj=reader, mode="r|") as tar:
                    for info in tar:
                        if info.name.lstrip("./") == member.lstrip("./") and info.isfile():
                            extracted = tar.extractfile(info)
                            return extracted.read() if extracted else None
        return None


def _safe_extract(tar: tarfile.TarFile, dest: Path) -> None:
    root = dest.resolve()
    for member in tar:
        member_path = (root / member.name).resolve()
        if not str(member_path).startswith(str(root) + os.sep) and member_path != root:
            raise InvalidObjectPath(f"tar member escapes destination: {member.name!r}")
        tar.extract(member, dest, filter="data")
