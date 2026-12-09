"""Pure helpers behind ``nsaas ls`` and ``nsaas doctor`` (unit-testable)."""

from __future__ import annotations

import json
import shutil
import subprocess
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

TERMINAL = {"COMPLETED", "FAILED", "CANCELLED"}


# ---------------------------------------------------------------------------
# nsaas ls
# ---------------------------------------------------------------------------
def filter_experiments(
    experiments: list[dict[str, Any]],
    *,
    mine: str | None = None,
    host: str | None = None,
    sim: str | None = None,
    status: str | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Client-side filtering so the CP stays a dumb `?limit=` endpoint."""
    wanted_status = status.upper() if status else None
    out: list[dict[str, Any]] = []
    for exp in experiments:
        origin = exp.get("origin_host") or exp.get("created_by_host")
        if mine and origin != mine:
            continue
        if host and origin != host:
            continue
        if sim and exp.get("sim_type") != sim:
            continue
        if wanted_status and exp.get("status") != wanted_status:
            continue
        out.append(exp)
        if len(out) >= limit:
            break
    return out


def progress_counts(counts: dict[str, int]) -> dict[str, int]:
    total = sum(counts.values())
    cached = int(counts.get("CACHED", 0))
    failed = int(counts.get("FAILED", 0))
    succeeded = int(counts.get("SUCCEEDED", 0))
    return {
        "total": total,
        "done": succeeded + cached,
        "succeeded": succeeded,
        "cached": cached,
        "failed": failed,
    }


def elapsed_seconds(exp: dict[str, Any], now: float) -> float:
    created = float(exp.get("created_at") or now)
    finished = exp.get("finished_at")
    return max(0.0, (float(finished) if finished else now) - created)


# ---------------------------------------------------------------------------
# nsaas doctor
# ---------------------------------------------------------------------------
def commit_relation(local: str | None, deployed: str | None, root: Path) -> str:
    """Return same / ahead / behind / diverged / unknown."""
    if not local or not deployed or "unknown" in {local, deployed}:
        return "unknown"
    if local == deployed:
        return "same"
    local_ahead = _is_ancestor(deployed, local, root)
    remote_ahead = _is_ancestor(local, deployed, root)
    if local_ahead and not remote_ahead:
        return "ahead"
    if remote_ahead and not local_ahead:
        return "behind"
    if not local_ahead and not remote_ahead:
        return "diverged"
    return "unknown"


def _is_ancestor(ancestor: str, descendant: str, root: Path) -> bool:
    try:
        out = subprocess.run(
            ["git", "merge-base", "--is-ancestor", ancestor, descendant],
            cwd=root, capture_output=True, text=True, timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return out.returncode == 0


def git_head(root: Path) -> str | None:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True, timeout=15
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


@dataclass(slots=True)
class CheckResult:
    name: str
    ok: bool
    detail: str = ""
    hint: str = ""


@dataclass(slots=True)
class DoctorReport:
    checks: list[CheckResult] = field(default_factory=list)

    def add(self, name: str, ok: bool, detail: str = "", hint: str = "") -> None:
        self.checks.append(CheckResult(name=name, ok=ok, detail=detail, hint=hint))

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)


def check_config(path: Path) -> CheckResult:
    if not path.is_file():
        return CheckResult("config", False, f"missing {path}", "run `nsaas join --role dev ...`")
    try:
        import yaml

        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except Exception as exc:
        return CheckResult("config", False, f"unreadable: {exc}")
    if not isinstance(data, dict) or not data.get("control_url"):
        return CheckResult("config", False, "control_url missing")
    if not data.get("token"):
        return CheckResult("config", False, "token missing")
    return CheckResult("config", True, f"{path} ({data['control_url']})")


def http_json(url: str, token: str | None = None, timeout: float = 5.0) -> dict[str, Any]:
    request = urllib.request.Request(url)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def check_control_plane(control_url: str, token: str) -> tuple[CheckResult, dict[str, Any] | None]:
    try:
        health = http_json(f"{control_url.rstrip('/')}/healthz")
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return CheckResult("control plane", False, f"unreachable: {exc}", "check tailscale / service"), None
    if health.get("status") != "ok":
        return CheckResult("control plane", False, f"unhealthy: {health}"), None
    try:
        version = http_json(f"{control_url.rstrip('/')}/api/v1/cluster/version", token)
    except urllib.error.HTTPError as exc:
        hint = "token rejected (401) — re-run `nsaas join`" if exc.code == 401 else f"HTTP {exc.code}"
        return CheckResult("auth", False, hint), None
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return CheckResult("auth", False, str(exc)), None
    return (
        CheckResult("control plane", True, f"healthy, api v{health.get('api_version')}"),
        version,
    )


def check_disk(path: Path, floor_gb: float = 5.0) -> CheckResult:
    try:
        usage = shutil.disk_usage(path)
    except OSError as exc:
        return CheckResult("disk", False, str(exc))
    free_gb = usage.free / 1024**3
    return CheckResult(
        "disk",
        free_gb >= floor_gb,
        f"{free_gb:.1f} GiB free at {path}",
        "" if free_gb >= floor_gb else f"below {floor_gb:.0f} GiB — run `nsaas gc`",
    )


def resolve_worker_config(*candidates: Path) -> Path | None:
    """First existing worker.yaml (supports the legacy ~/.local/nsaas path)."""
    for path in candidates:
        if path.is_file():
            return path
    return None


def check_worker(worker_config: Path, os_name: str, control_port: int = 8099) -> CheckResult:
    if not worker_config.is_file():
        return CheckResult("worker", True, "not a worker on this host")
    try:
        state = http_json(f"http://127.0.0.1:{control_port}/state", timeout=3.0)
        return CheckResult(
            "worker", True, f"local agent up: {state.get('status')} ({len(state.get('running_slots') or [])} slots)"
        )
    except (urllib.error.URLError, OSError, ValueError):
        pass
    if os_name == "linux":
        try:
            out = subprocess.run(
                ["systemctl", "--user", "is-active", "nsaas-worker.service"],
                capture_output=True, text=True, timeout=10,
            )
            state = out.stdout.strip()
            return CheckResult(
                "worker", state == "active", f"systemd user unit: {state}", "systemctl --user restart nsaas-worker"
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return CheckResult("worker", False, f"cannot query systemd: {exc}")
    try:
        out = subprocess.run(["launchctl", "list"], capture_output=True, text=True, timeout=10)
        present = "com.nsaas.worker" in out.stdout
        return CheckResult(
            "worker", present, "launchd agent " + ("loaded" if present else "absent"), "re-run `nsaas join`"
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return CheckResult("worker", False, f"cannot query launchd: {exc}")
