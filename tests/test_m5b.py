"""M5B: multi-seat CLI (``ls`` / ``doctor``) and non-Go deploy paths."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
from cli import insight
from cli.deploy import changed_paths, should_rebuild_worker
from cli.insight import filter_experiments, progress_counts
from rich.console import Console
from typer.testing import CliRunner

# ---------------------------------------------------------------------------
# nsaas ls helpers
# ---------------------------------------------------------------------------
EXPERIMENTS = [
    {
        "exp_id": "exp_aaaaaaaaaa",
        "name": "ccl",
        "sim_type": "ns3",
        "origin_host": "dev-laptop",
        "stream_key": "ccl:main",
        "status": "RUNNING",
        "created_at": 1000.0,
        "counts": {"RUNNING": 2, "SUCCEEDED": 3, "CACHED": 1, "FAILED": 0},
    },
    {
        "exp_id": "exp_bbbbbbbbbb",
        "name": "days",
        "sim_type": "days",
        "origin_host": "node-c",
        "stream_key": "days:main",
        "status": "COMPLETED",
        "created_at": 1000.0,
        "finished_at": 1300.0,
        "counts": {"SUCCEEDED": 4},
    },
    {
        "exp_id": "exp_cccccccccc",
        "name": "cmake",
        "sim_type": "mock",
        "origin_host": "node-b",
        "stream_key": "cmake:main",
        "status": "COMPLETED",
        "created_at": 1000.0,
        "finished_at": 1010.0,
        "counts": {"SUCCEEDED": 6},
    },
]


def test_filter_experiments_by_mine_host_sim_status() -> None:
    assert [e["exp_id"][-2:] for e in filter_experiments(EXPERIMENTS, mine="node-b")] == ["cc"]
    assert len(filter_experiments(EXPERIMENTS, host="node-c")) == 1
    assert len(filter_experiments(EXPERIMENTS, sim="ns3")) == 1
    assert len(filter_experiments(EXPERIMENTS, status="completed")) == 2
    assert len(filter_experiments(EXPERIMENTS, status="running")) == 1


def test_filter_experiments_limit_and_fallbacks() -> None:
    assert len(filter_experiments(EXPERIMENTS, limit=2)) == 2
    legacy = [{"exp_id": "exp_d", "name": "x", "sim_type": "ns3", "created_by_host": "h1"}]
    assert filter_experiments(legacy, mine="h1")[0]["exp_id"] == "exp_d"


def test_progress_counts_and_elapsed() -> None:
    counts = progress_counts(EXPERIMENTS[0]["counts"])
    assert counts == {"total": 6, "done": 4, "succeeded": 3, "cached": 1, "failed": 0}
    assert insight.elapsed_seconds(EXPERIMENTS[1], now=9999) == 300.0
    assert insight.elapsed_seconds(EXPERIMENTS[0], now=1060) == 60.0


# ---------------------------------------------------------------------------
# nsaas doctor helpers
# ---------------------------------------------------------------------------
def _git(root: Path, *args: str) -> str:
    out = subprocess.run(
        ["git", "-c", "user.email=a@b", "-c", "user.name=t", *args],
        cwd=root, capture_output=True, text=True, check=True,
    )
    return out.stdout.strip()


@pytest.fixture()
def git_repo(tmp_path: Path) -> Path:
    _git(tmp_path, "init", "-q", "-b", "main")
    (tmp_path / "a.txt").write_text("a\n")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "one")
    return tmp_path


def test_commit_relation_same_ahead_behind_diverged(git_repo: Path) -> None:
    first = insight.git_head(git_repo)
    assert insight.commit_relation(first, first, git_repo) == "same"

    (git_repo / "a.txt").write_text("a2\n")
    _git(git_repo, "commit", "-qam", "two")
    second = insight.git_head(git_repo)
    assert insight.commit_relation(second, first, git_repo) == "ahead"
    assert insight.commit_relation(first, second, git_repo) == "behind"

    _git(git_repo, "checkout", "-q", "-b", "side", first)
    (git_repo / "b.txt").write_text("b\n")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-q", "-m", "side")
    assert insight.commit_relation(insight.git_head(git_repo), second, git_repo) == "diverged"
    assert insight.commit_relation(None, second, git_repo) == "unknown"


def test_check_config_reports_missing_and_bad(tmp_path: Path) -> None:
    missing = insight.check_config(tmp_path / "nope.yaml")
    assert not missing.ok and "missing" in missing.detail

    bad = tmp_path / "bad.yaml"
    bad.write_text("control_url: http://x\n")
    assert not insight.check_config(bad).ok

    good = tmp_path / "config.yaml"
    good.write_text("control_url: http://x:8080\ntoken: tok\n")
    result = insight.check_config(good)
    assert result.ok and "http://x:8080" in result.detail


def test_check_disk_floor(tmp_path: Path) -> None:
    assert insight.check_disk(tmp_path, floor_gb=0.0).ok
    assert not insight.check_disk(tmp_path, floor_gb=10**9).ok


def test_doctor_report_fails_when_any_check_fails() -> None:
    report = insight.DoctorReport()
    report.add("a", True, "fine")
    assert report.ok
    report.add("b", False, "broken", "do something")
    assert not report.ok


# ---------------------------------------------------------------------------
# deploy: skip the Go rebuild when worker/ did not change
# ---------------------------------------------------------------------------
BINARIES = [
    {"os": "linux", "arch": "amd64"},
    {"os": "darwin", "arch": "arm64"},
]


def test_should_rebuild_worker_decisions() -> None:
    assert should_rebuild_worker([], BINARIES) == (
        False,
        "worker/ unchanged and both binaries are already published",
    )
    rebuild, reason = should_rebuild_worker(["worker/exec.go"], BINARIES)
    assert rebuild and "1 file(s) changed" in reason
    rebuild, reason = should_rebuild_worker([], BINARIES[:1])
    assert rebuild and "darwin/arm64" in reason
    rebuild, reason = should_rebuild_worker([], BINARIES, force=True)
    assert rebuild and "--rebuild-worker" in reason


def test_changed_paths_scoped_to_worker(git_repo: Path) -> None:
    first = insight.git_head(git_repo)
    (git_repo / "worker").mkdir()
    (git_repo / "worker" / "exec.go").write_text("package main\n")
    (git_repo / "cli.py").write_text("x = 1\n")
    _git(git_repo, "add", ".")
    _git(git_repo, "commit", "-q", "-m", "two")
    head = insight.git_head(git_repo)
    assert changed_paths(git_repo, first, head) == ["worker/exec.go"]
    assert changed_paths(git_repo, first, head, scope="control_plane/") == []
    assert changed_paths(git_repo, None, head) == []
    assert changed_paths(git_repo, head, head) == []


# ---------------------------------------------------------------------------
# CLI wiring (no network): `nsaas ls` prints one row per experiment
# ---------------------------------------------------------------------------
class _FakeApi:
    def __init__(self, experiments: list[dict]) -> None:
        self._experiments = experiments

    def __enter__(self) -> _FakeApi:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def experiments(self, limit: int = 20) -> list[dict]:
        return self._experiments[:limit]


def _run_ls(monkeypatch, args: list[str]) -> str:
    import cli.main as main

    monkeypatch.setattr(main, "_api", lambda: _FakeApi(EXPERIMENTS))
    rec = Console(record=True, width=200)
    monkeypatch.setattr(main, "console", rec)
    result = CliRunner().invoke(main.app, ["ls", *args])
    assert result.exit_code == 0, result.output
    return rec.export_text()


def test_ls_cli_lists_all_and_filters(monkeypatch) -> None:
    text = _run_ls(monkeypatch, [])
    assert "ccl" in text and "days" in text and "cmake" in text
    assert "dev-laptop" in text

    filtered = _run_ls(monkeypatch, ["--sim", "days"])
    assert "days" in filtered and "ccl" not in filtered

    limited = _run_ls(monkeypatch, ["--limit", "1"])
    assert "ccl" in limited and "cmake" not in limited


def _patch_doctor(monkeypatch, tmp_path: Path, control_ok: bool = True):
    import cli.deploy as deploy_mod
    import cli.main as main
    from cli.client import Config

    monkeypatch.setattr(Config, "load", classmethod(lambda cls: cls("http://cp:8080", "tok", None)))
    monkeypatch.setattr(deploy_mod, "repo_root", lambda: tmp_path)
    monkeypatch.setattr(
        insight, "check_config", lambda path: insight.CheckResult("config", True, str(path))
    )
    monkeypatch.setattr(
        insight,
        "check_control_plane",
        lambda url, token: (
            insight.CheckResult("control plane", control_ok, "healthy" if control_ok else "down"),
            {"deployed_commit": "deadbeef"} if control_ok else None,
        ),
    )
    monkeypatch.setattr(insight, "git_head", lambda root: "deadbeef")
    monkeypatch.setattr(insight, "check_disk", lambda path: insight.CheckResult("disk", True, "ok"))
    monkeypatch.setattr(insight, "check_worker", lambda *a, **k: insight.CheckResult("worker", True, "up"))
    rec = Console(record=True, width=200)
    monkeypatch.setattr(main, "console", rec)
    return main, rec


def test_doctor_cli_passes_and_fails(monkeypatch, tmp_path: Path) -> None:
    main, rec = _patch_doctor(monkeypatch, tmp_path)
    result = CliRunner().invoke(main.app, ["doctor"])
    assert result.exit_code == 0, result.output
    assert "deadbee" in rec.export_text()

    main, _ = _patch_doctor(monkeypatch, tmp_path, control_ok=False)
    result = CliRunner().invoke(main.app, ["doctor"])
    assert result.exit_code == 1


def test_resolve_worker_config_prefers_canonical_then_legacy(tmp_path: Path) -> None:
    canonical = tmp_path / "config" / "worker.yaml"
    legacy = tmp_path / "local" / "worker.yaml"
    assert insight.resolve_worker_config(canonical, legacy) is None
    legacy.parent.mkdir(parents=True)
    legacy.write_text("node_id: n\n")
    assert insight.resolve_worker_config(canonical, legacy) == legacy
    canonical.parent.mkdir(parents=True)
    canonical.write_text("node_id: n\n")
    assert insight.resolve_worker_config(canonical, legacy) == canonical


def test_control_unit_keeps_the_restart_window_short() -> None:
    """Long worker long-polls must not keep the old CP alive past the grace."""
    import cli.deploy as deploy_mod

    unit = deploy_mod.CONTROL_UNIT.format(remote_dir="nsaas", port=8080)
    assert "--timeout-graceful-shutdown 5" in unit
    assert "Restart=always" in unit
    assert "/home/dev/nsaas/.venv" not in unit  # $HOME expands remotely
    assert "ExecStart=$HOME/nsaas/.venv/bin/python" in unit


def test_guard_says_behind_when_deployed_commit_is_unfetched(git_repo: Path) -> None:
    import cli.deploy as deploy_mod

    head = insight.git_head(git_repo)
    assert not deploy_mod.has_commit("0" * 40, git_repo)
    with pytest.raises(deploy_mod.DeployError) as excinfo:
        deploy_mod.guard(
            deployed_commit="0" * 40, head=head, root=git_repo, force=False, allow_dirty=False
        )
    assert "BEHIND" in str(excinfo.value)
    assert "git pull" in str(excinfo.value)
