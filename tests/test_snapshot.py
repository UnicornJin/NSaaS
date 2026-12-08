"""Source fingerprinting: determinism, exclusions, packing."""

from __future__ import annotations

import io
import tarfile
from pathlib import Path

import zstandard
from control_plane.models import FingerprintSpec
from control_plane.snapshot import compute_tree_hash, iter_sources, pack_snapshot


def _write(root: Path, rel: str, content: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _rels(files: list[tuple[str, Path]]) -> set[str]:
    return {rel for rel, _ in files}


def test_excludes_build_artifacts_and_vcs(tmp_path: Path) -> None:
    _write(tmp_path, "src/main.cpp", "int main(){return 0;}\n")
    _write(tmp_path, "CMakeLists.txt", "project(x)\n")
    _write(tmp_path, "build/CMakeCache.txt", "cache\n")
    _write(tmp_path, "build/obj/main.o", "binary\n")
    _write(tmp_path, ".git/config", "[core]\n")
    _write(tmp_path, "cmake-cache/state.bin", "x\n")

    hash_a, files = compute_tree_hash(tmp_path, FingerprintSpec())
    assert _rels(files) == {"src/main.cpp", "CMakeLists.txt"}

    # Adding build output must not change the tree hash.
    _write(tmp_path, "build/other.o", "more\n")
    hash_b, _ = compute_tree_hash(tmp_path, FingerprintSpec())
    assert hash_a == hash_b


def test_hash_changes_only_with_source_content(tmp_path: Path) -> None:
    _write(tmp_path, "a.cpp", "int a(){return 1;}\n")
    _write(tmp_path, "b.cpp", "int b(){return 2;}\n")
    h1, _ = compute_tree_hash(tmp_path, FingerprintSpec())

    _write(tmp_path, "a.cpp", "int a(){return 42;}\n")
    h2, _ = compute_tree_hash(tmp_path, FingerprintSpec())
    assert h1 != h2

    # Untracked-but-new source file changes the hash as well.
    _write(tmp_path, "c.cpp", "int c(){return 3;}\n")
    h3, _ = compute_tree_hash(tmp_path, FingerprintSpec())
    assert h3 != h2

    # Whitespace-only metadata (mtime) must not.
    (tmp_path / "c.cpp").touch()
    h4, _ = compute_tree_hash(tmp_path, FingerprintSpec())
    assert h4 == h3


def test_adapter_specific_excludes(tmp_path: Path) -> None:
    _write(tmp_path, "scratch/sim.cc", "// sim\n")
    _write(tmp_path, "traces/run.pcap", "pcap\n")
    _write(tmp_path, "traces/flow.xml", "<xml/>\n")

    spec = FingerprintSpec(include=["**/*"], exclude=["**/*.pcap", "traces/**"])
    _, files = compute_tree_hash(tmp_path, spec)
    assert _rels(files) == {"scratch/sim.cc"}


def test_include_filters_restrict_tree(tmp_path: Path) -> None:
    _write(tmp_path, "src/a.cpp", "a\n")
    _write(tmp_path, "docs/readme.md", "# hi\n")
    _, files = compute_tree_hash(tmp_path, FingerprintSpec(include=["src/**"], exclude=[]))
    assert _rels(files) == {"src/a.cpp"}


def test_pack_snapshot_roundtrip(tmp_path: Path) -> None:
    _write(tmp_path, "src/main.cpp", "int main(){}\n")
    _write(tmp_path, "CMakeLists.txt", "project(x)\n")
    _, files = compute_tree_hash(tmp_path, FingerprintSpec())

    archive = tmp_path / "out" / "snap.tar.zst"
    size = pack_snapshot(files, archive)
    assert size > 0
    assert list(archive.parent.glob("*.part")) == []

    with archive.open("rb") as raw:
        with zstandard.ZstdDecompressor().stream_reader(raw) as reader:
            with tarfile.open(fileobj=reader, mode="r|") as tar:
                names = {member.name for member in tar}
    assert names == {"src/main.cpp", "CMakeLists.txt"}


def test_pack_is_byte_identical_across_runs(tmp_path: Path) -> None:
    _write(tmp_path, "a.cpp", "int a;\n")
    _, files = compute_tree_hash(tmp_path, FingerprintSpec())
    first = tmp_path / "1.tar.zst"
    second = tmp_path / "2.tar.zst"
    pack_snapshot(files, first)
    pack_snapshot(files, second)
    assert first.read_bytes() == second.read_bytes()


def test_iter_sources_sorted(tmp_path: Path) -> None:
    for name in ("z.cpp", "a.cpp", "m/b.cpp"):
        _write(tmp_path, name, "x\n")
    files = iter_sources(tmp_path, FingerprintSpec())
    assert [rel for rel, _ in files] == ["a.cpp", "m/b.cpp", "z.cpp"]


def test_missing_repo_raises(tmp_path: Path) -> None:
    try:
        compute_tree_hash(tmp_path / "nope", FingerprintSpec())
    except FileNotFoundError:
        return
    raise AssertionError("expected FileNotFoundError")


def test_pack_streams_large_enough_payload(tmp_path: Path) -> None:
    payload = "x" * 200_000
    _write(tmp_path, "big.cpp", payload)
    _, files = compute_tree_hash(tmp_path, FingerprintSpec())
    archive = tmp_path / "big.tar.zst"
    pack_snapshot(files, archive)
    buf = io.BytesIO(archive.read_bytes())
    assert len(buf.getvalue()) < len(payload)  # compresses
