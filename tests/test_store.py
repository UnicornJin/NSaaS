"""Object store: atomic writes, traversal rejection, disk floor."""

from __future__ import annotations

from pathlib import Path

import pytest
from control_plane.store import InvalidObjectPath, ObjectStore, StorageFull
from tests.conftest import make_tar_zst


def test_put_and_get_roundtrip(store: ObjectStore) -> None:
    store.put_bytes("logs/slot_1/stdout.log", b"hello\n")
    assert store.exists("logs/slot_1/stdout.log")
    with store.open_read("logs/slot_1/stdout.log") as fh:
        assert fh.read() == b"hello\n"


@pytest.mark.parametrize("bad", ["../escape", "/abs/path", "a/../../b", ""])
def test_rejects_path_traversal(store: ObjectStore, bad: str) -> None:
    with pytest.raises(InvalidObjectPath):
        store.resolve(bad)


def test_floor_refuses_writes(tmp_path: Path) -> None:
    store = ObjectStore(tmp_path / "store", floor_gb=10**9)
    with pytest.raises(StorageFull):
        store.put_bytes("x/y.bin", b"data")


def test_extract_tar_zst_and_read_member(store: ObjectStore, tmp_path: Path) -> None:
    make_tar_zst(store, "results/s1/result_s1.tar.zst", {"metrics.json": '{"ok": true}', "stdout.log": "hi"})
    dest = tmp_path / "out"
    store.extract_tar_zst("results/s1/result_s1.tar.zst", dest)
    assert (dest / "metrics.json").read_text() == '{"ok": true}'
    assert store.read_member("results/s1/result_s1.tar.zst", "stdout.log") == b"hi"
    assert store.read_member("results/s1/result_s1.tar.zst", "missing") is None
