"""Deterministic source fingerprinting and snapshot packing.

The tree hash covers exactly what the adapter's ``FingerprintSpec`` declares:
Git-tracked files, uncommitted working-tree modifications and untracked source
files (all of them are simply "what is on disk"), while build outputs,
``.git/``, caches and simulator artifacts are excluded.

``tree_hash = sha256( sorted(relpath, size, sha256(content)) )``

The same filtered file set is packed into ``snapshots/<tree_hash>.tar.zst`` so a
worker can materialise the exact tree the hash describes.
"""

from __future__ import annotations

import hashlib
import os
import re
import subprocess
import tarfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import zstandard

from control_plane.models import FingerprintSpec

# Never shipped to workers: VCS data, build outputs, editor/OS noise.
ALWAYS_EXCLUDED = (
    ".git",
    "build",
    "cmake-cache",
    "target",
    "__pycache__",
    ".venv",
    "venv",
    "node_modules",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    "*.o",
    "*.a",
    "*.so",
    "*.dylib",
    "*.pyc",
    ".DS_Store",
    "nsaas_*.yaml",
    "nsaas_*.yml",
)

MAX_SNAPSHOT_BYTES = 2 * 1024**3


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Translate a path glob into a regex (``**`` spans segments, ``*`` does not)."""
    pattern = pattern.strip()
    if pattern.startswith("./"):
        pattern = pattern[2:]
    pattern = pattern.rstrip("/")
    out: list[str] = []
    i = 0
    while i < len(pattern):
        ch = pattern[i]
        if ch == "*":
            if pattern.startswith("**/", i):
                out.append(r"(?:[^/]+/)*")
                i += 3
                continue
            if pattern.startswith("**", i):
                out.append(r".*")
                i += 2
                continue
            out.append(r"[^/]*")
            i += 1
            continue
        if ch == "?":
            out.append(r"[^/]")
            i += 1
            continue
        out.append(re.escape(ch))
        i += 1
    return re.compile("^" + "".join(out) + "$")


@dataclass(slots=True)
class Matcher:
    include: list[re.Pattern[str]]
    exclude: list[re.Pattern[str]]

    def is_excluded(self, rel: str) -> bool:
        return any(_match_with_parents(p, rel) for p in self.exclude)

    def matches(self, rel: str) -> bool:
        if self.is_excluded(rel):
            return False
        if not self.include:
            return True
        return any(_match_with_parents(p, rel) for p in self.include)


def _match_with_parents(pattern: re.Pattern[str], rel: str) -> bool:
    """Match a path, and also treat a matching directory as excluding its subtree."""
    if pattern.match(rel):
        return True
    parts = rel.split("/")
    for i in range(1, len(parts)):
        if pattern.match("/".join(parts[:i])):
            return True
    return False


def build_matcher(spec: FingerprintSpec) -> Matcher:
    excludes = list(ALWAYS_EXCLUDED) + list(spec.exclude)
    includes = list(spec.include) or ["**/*"]
    return Matcher(
        include=[_glob_to_regex(p) for p in includes],
        exclude=[_glob_to_regex(p) for p in excludes],
    )


def iter_sources(root: Path, spec: FingerprintSpec) -> list[tuple[str, Path]]:
    """Return ``(relative_posix_path, absolute_path)`` sorted by relative path."""
    root = Path(root).resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"repo not found: {root}")
    matcher = build_matcher(spec)
    found: list[tuple[str, Path]] = []
    for dirpath, dirnames, filenames in os.walk(root):
        # Prune only excluded directories; a directory that merely does not
        # match the include list may still contain matching files.
        dirnames[:] = sorted(
            d for d in dirnames if not matcher.is_excluded(_rel(root, Path(dirpath) / d))
        )
        for name in sorted(filenames):
            path = Path(dirpath) / name
            rel = _rel(root, path)
            if not matcher.matches(rel):
                continue
            if path.is_symlink() or not path.is_file():
                continue
            found.append((rel, path))
    found.sort(key=lambda item: item[0])
    return found


def _rel(root: Path, path: Path) -> str:
    return path.relative_to(root).as_posix()


def compute_tree_hash(root: Path, spec: FingerprintSpec) -> tuple[str, list[tuple[str, Path]]]:
    files = iter_sources(root, spec)
    digest = hashlib.sha256()
    for rel, path in files:
        content_hash = _file_sha256(path)
        digest.update(f"{rel}\0{path.stat().st_size}\0{content_hash}\n".encode())
    return digest.hexdigest(), files


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 512), b""):
            h.update(chunk)
    return h.hexdigest()


def pack_snapshot(
    files: Iterable[tuple[str, Path]], dest: Path, *, level: int = 10
) -> int:
    """Write a deterministic ``.tar.zst`` of the given files, return byte size."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with tmp.open("wb") as raw:
        compressor = zstandard.ZstdCompressor(level=level, threads=0)
        with compressor.stream_writer(raw, closefd=False) as zw:
            with tarfile.open(fileobj=zw, mode="w|") as tar:
                for rel, path in files:
                    info = tar.gettarinfo(str(path), arcname=rel)
                    info.uid = info.gid = 0
                    info.uname = info.gname = ""
                    info.mtime = 0
                    with path.open("rb") as fh:
                        tar.addfile(info, fh)
    os.replace(tmp, dest)
    return dest.stat().st_size


def git_remote(root: Path) -> str | None:
    try:
        out = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=root, capture_output=True, text=True, timeout=15, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    remote = out.stdout.strip()
    return remote or None


def compute_repo_id(root: Path, explicit: str | None = None) -> str:
    """Globally unique project id.

    Two machines can both have ``~/ns-3-dev``; keying workspaces by directory
    name alone would make them share a build workspace. The id therefore hashes
    the git origin (or ``host:path`` when there is no remote) and keeps a
    readable directory-name prefix.
    """
    if explicit:
        return explicit
    root = Path(root).resolve()
    basis = git_remote(root) or f"{os.uname().nodename}:{root}"
    digest = hashlib.sha256(basis.encode("utf-8")).hexdigest()[:8]
    return f"{root.name}-{digest}"


def git_metadata(root: Path) -> dict[str, str | None]:
    def run(*args: str) -> str | None:
        try:
            out = subprocess.run(
                ["git", *args], cwd=root, capture_output=True, text=True, timeout=20, check=False
            )
        except (OSError, subprocess.SubprocessError):
            return None
        if out.returncode != 0:
            return None
        return out.stdout.strip()

    branch = run("rev-parse", "--abbrev-ref", "HEAD")
    commit = run("rev-parse", "HEAD")
    return {"git_branch": branch, "git_commit": commit}


def working_diff(root: Path) -> bytes | None:
    """``git diff HEAD`` (tracked modifications) for provenance, or ``None``."""
    try:
        out = subprocess.run(
            ["git", "diff", "HEAD", "--binary", "--", "."], cwd=root, capture_output=True, timeout=60, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0 or not out.stdout:
        return None
    return out.stdout
