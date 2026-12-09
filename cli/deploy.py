"""``nsaas cluster deploy`` — guarded, rolling framework deployment."""

from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any

import httpx


class DeployError(RuntimeError):
    pass


# Must match worker/config.go agentVersion; used to verify the rolling restart.
WORKER_VERSION = "0.2.0"


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _run(cmd: list[str], *, cwd: Path | None = None, check: bool = True, timeout: float = 3600) -> subprocess.CompletedProcess:
    result = subprocess.run(cmd, cwd=str(cwd) if cwd else None, capture_output=True, text=True, timeout=timeout)
    if check and result.returncode != 0:
        raise DeployError(f"command failed ({result.returncode}): {' '.join(cmd)}\n{result.stderr.strip()}")
    return result


def git(*args: str, cwd: Path | None = None) -> str:
    return _run(["git", *args], cwd=cwd).stdout.strip()


def current_commit(root: Path) -> str:
    return git("rev-parse", "HEAD", cwd=root)


def short(commit: str) -> str:
    return commit[:7]


def is_ancestor(ancestor: str, descendant: str, root: Path) -> bool:
    result = _run(["git", "merge-base", "--is-ancestor", ancestor, descendant], cwd=root, check=False)
    return result.returncode == 0


def dirty_paths(root: Path) -> list[str]:
    out = git("status", "--porcelain", cwd=root)
    return [line for line in out.splitlines() if line.strip()]


def has_commit(commit: str, root: Path) -> bool:
    try:
        out = subprocess.run(
            ["git", "cat-file", "-e", f"{commit}^{{commit}}"],
            cwd=str(root), capture_output=True, text=True, timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return out.returncode == 0


def guard(
    *,
    deployed_commit: str,
    head: str,
    root: Path,
    force: bool,
    allow_dirty: bool,
) -> list[str]:
    """Fast-forward + clean-tree guard. Returns warnings, raises DeployError."""
    warnings: list[str] = []
    if deployed_commit and deployed_commit not in {"unknown", "none"} and deployed_commit != head:
        if not is_ancestor(deployed_commit, head, root):
            if not force:
                if not has_commit(deployed_commit, root):
                    # The deployed commit is not even in this clone: definitely stale.
                    reason = (
                        f"local HEAD {short(head)} is BEHIND deployed "
                        f"{short(deployed_commit)} (commit not fetched yet)"
                    )
                    raise DeployError(
                        f"refusing to deploy: {reason}.\n"
                        "Run `git pull origin main` first, or re-run with --force."
                    )
                behind = is_ancestor(head, deployed_commit, root)
                reason = (
                    f"local HEAD {short(head)} is BEHIND deployed {short(deployed_commit)}"
                    if behind
                    else f"local HEAD {short(head)} DIVERGED from deployed {short(deployed_commit)}"
                )
                raise DeployError(
                    f"refusing to deploy: {reason}.\n"
                    "Fast-forward your branch onto the deployed commit, or re-run with --force."
                )
            warnings.append(
                f"--force: skipping fast-forward guard ({short(deployed_commit)} -> {short(head)})"
            )

    dirty = dirty_paths(root)
    if dirty:
        if not allow_dirty:
            preview = "\n".join(f"  {line}" for line in dirty[:10])
            raise DeployError(
                "refusing to deploy: working tree has uncommitted changes:\n"
                f"{preview}\nCommit or stash them, or re-run with --allow-dirty."
            )
        warnings.append(f"--allow-dirty: {len(dirty)} uncommitted path(s) included")
    return warnings


def changed_paths(root: Path, deployed: str | None, head: str, scope: str = "worker/") -> list[str]:
    """Files under ``scope`` that changed between the deployed commit and HEAD."""
    if not deployed or deployed in {"unknown", "none"} or deployed == head:
        return []
    out = subprocess.run(
        ["git", "diff", "--name-only", f"{deployed}..{head}", "--", scope],
        cwd=str(root), capture_output=True, text=True, timeout=60,
    )
    if out.returncode != 0:
        return []
    return [line for line in out.stdout.splitlines() if line.strip()]


def should_rebuild_worker(
    changed: list[str], available: list[dict[str, Any]], force: bool = False
) -> tuple[bool, str]:
    """Decide whether a deploy needs Go cross-compilation + a worker roll."""
    if force:
        return True, "--rebuild-worker requested"
    if changed:
        return True, f"{len(changed)} file(s) changed under worker/"
    have = {(b.get("os"), b.get("arch")) for b in available}
    required = {("linux", "amd64"), ("darwin", "arm64")}
    if required <= have:
        return False, "worker/ unchanged and both binaries are already published"
    missing = ", ".join(f"{o}/{a}" for o, a in sorted(required - have))
    return True, f"published binaries missing ({missing})"


def build_worker(root: Path, os_name: str, arch: str, dist: Path) -> Path:
    dist.mkdir(parents=True, exist_ok=True)
    out = dist / f"nsaas-worker-{os_name}-{arch}"
    env = {**os.environ, "CGO_ENABLED": "0", "GOOS": os_name, "GOARCH": arch}
    result = subprocess.run(
        ["go", "build", "-trimpath", "-ldflags", "-s -w", "-o", str(out), "."],
        cwd=str(root / "worker"), env=env, capture_output=True, text=True, timeout=1800,
    )
    if result.returncode != 0:
        raise DeployError(f"go build {os_name}/{arch} failed:\n{result.stderr.strip()}")
    return out


def upload_binaries(base_url: str, token: str, binaries: list[Path]) -> None:
    with httpx.Client(base_url=base_url, timeout=300.0) as client:
        for path in binaries:
            name = path.name
            with path.open("rb") as fh:
                response = client.put(
                    f"/api/v1/objects/binaries/{name}",
                    content=fh,
                    headers={"Authorization": f"Bearer {token}"},
                )
            response.raise_for_status()


def sync_sources(root: Path, control_host: str, remote_dir: str) -> None:
    _run(
        [
            "rsync", "-az",
            "--exclude", ".git", "--exclude", ".venv", "--exclude", "dist",
            "--exclude", "__pycache__", "--exclude", ".pytest_cache",
            "--exclude", ".ruff_cache", "--exclude", ".mypy_cache",
            "--exclude", "nsaas-results",
            f"{root}/", f"{control_host}:{remote_dir}/",
        ]
    )


# The unit is written on every deploy so every seat (including Go-less ones)
# converges on the same flags. `--timeout-graceful-shutdown` keeps the restart
# window small: worker long-polls (`?wait=20`) would otherwise hold the old
# process open long enough for its scheduler to reap every node as OFFLINE.
CONTROL_UNIT = """[Unit]
Description=NSaaS Control Plane
After=network-online.target

[Service]
Type=simple
WorkingDirectory=$HOME/{remote_dir}
EnvironmentFile=$HOME/.config/nsaas/control.env
ExecStart=$HOME/{remote_dir}/.venv/bin/python -m uvicorn control_plane.app:create_app \
    --factory --host 0.0.0.0 --port {port} --timeout-graceful-shutdown 5
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
"""


def update_control_plane(
    control_host: str, remote_dir: str, commit: str, token: str,
    timeout: float = 900.0, port: int = 8080,
) -> str:
    unit = CONTROL_UNIT.format(remote_dir=remote_dir, port=port)
    script = f"""set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
cd "$HOME/{remote_dir}"
uv sync --python 3.12 --quiet
# The deploy target is also a dev checkout on some seats; rsync skips .git, so
# keep its index in step with what we just pushed or it looks permanently dirty.
if git -C "$HOME/{remote_dir}" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  git -C "$HOME/{remote_dir}" fetch -q origin main >/dev/null 2>&1 || true
  git -C "$HOME/{remote_dir}" reset -q --hard "{commit}" >/dev/null 2>&1 || true
fi
mkdir -p "$HOME/.config/nsaas" "$HOME/.local/nsaas/store"
cat > "$HOME/.config/nsaas/control.env" <<ENV
NSAAS_DATA_DIR=$HOME/.local/nsaas
NSAAS_STORE_DIR=$HOME/.local/nsaas/store
NSAAS_STORE_FLOOR_GB=50
NSAAS_TOKEN={token}
NSAAS_DEPLOYED_COMMIT={commit}
ENV
chmod 600 "$HOME/.config/nsaas/control.env"
mkdir -p "$HOME/.config/systemd/user"
cat > "$HOME/.config/systemd/user/nsaas-control.service" <<UNIT
{unit}
UNIT
systemctl --user daemon-reload
systemctl --user restart nsaas-control.service
"""
    result = subprocess.run(
        ["ssh", control_host, "bash -s"],
        input=script, capture_output=True, text=True, timeout=timeout,
    )
    if result.returncode != 0:
        raise DeployError(f"control plane update failed:\n{result.stderr.strip()}")
    return result.stdout.strip()


def wait_healthz(control_host: str, port: int = 8080, timeout: float = 60.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last_error = ""
    while time.time() < deadline:
        result = subprocess.run(
            ["ssh", control_host, f"curl -fsS --max-time 3 http://127.0.0.1:{port}/healthz"],
            capture_output=True, text=True,
        )
        if result.returncode == 0:
            try:
                return json.loads(result.stdout)
            except json.JSONDecodeError:
                pass
        last_error = result.stderr.strip()
        time.sleep(1.0)
    raise DeployError(f"control plane did not become healthy: {last_error}")


def node_state(base_url: str, token: str, node_id: str) -> dict[str, Any] | None:
    with httpx.Client(base_url=base_url, timeout=15.0) as client:
        nodes = client.get(
            "/api/v1/cluster/nodes", headers={"Authorization": f"Bearer {token}"}
        ).json()
    for node in nodes:
        if node["node_id"] == node_id:
            return node
    return None


def set_state(base_url: str, token: str, node_id: str, state: str) -> None:
    with httpx.Client(base_url=base_url, timeout=15.0) as client:
        response = client.post(
            f"/api/v1/cluster/nodes/{node_id}/state",
            json={"state": state},
            headers={"Authorization": f"Bearer {token}"},
        )
        response.raise_for_status()


def local_running_slots(host: str) -> int:
    result = subprocess.run(
        ["ssh", host, "curl -fsS --max-time 3 http://127.0.0.1:8099/state"],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        return 0
    try:
        payload = json.loads(result.stdout)
        return len(payload.get("running_slots") or [])
    except (json.JSONDecodeError, TypeError, ValueError):
        return 0


def drain(host: str, node_id: str, timeout: float) -> int:
    deadline = time.time() + timeout
    remaining = local_running_slots(host)
    while time.time() < deadline and remaining > 0:
        time.sleep(1.0)
        remaining = local_running_slots(host)
    return remaining


# Merge helper shared by the remote patch script and the unit tests.
MERGE_CONFIG_SRC = r"""
import re


def merge_config(text, updates, force=False):
    # Set-if-missing by default; force rewrites existing keys too.
    for key, value in updates.items():
        pattern = rf"^\s*{re.escape(key)}:.*$"
        if re.search(pattern, text, re.MULTILINE):
            if force:
                text = re.sub(pattern, f"{key}: {value}", text, flags=re.MULTILINE)
        else:
            if not text.endswith("\n"):
                text += "\n"
            text += f"{key}: {value}\n"
    return text
"""

WORKER_CONFIG_PATCH = (
    MERGE_CONFIG_SRC
    + r"""
import json, pathlib

payload = json.loads(r'''__UPDATES__''')
path = pathlib.Path.home() / ".config" / "nsaas" / "worker.yaml"
if path.is_file():
    text = path.read_text()
    text = merge_config(text, payload["updates"], force=bool(payload.get("force")))
    path.write_text(text)
    print("patched", path, "force=" + str(bool(payload.get("force"))))
"""
)


def ensure_worker_config(host: str, node: dict[str, Any], force: bool = False) -> None:
    """Merge the current GC/LRU knobs into the node's worker.yaml.

    Small-disk nodes (node-c, 38 GiB) keep fewer workspaces and artifacts; the
    values are derived from the reported free space so the policy follows the
    hardware instead of a hardcoded host list.
    """
    small = int(node.get("disk_free_gb") or 0) < 60
    updates = {
        "max_cached_artifacts": "3" if small else "10",
        "max_total_workspaces": "2" if small else "6",
        "keep_failed_slots": "5",
        "build_lock_wait_sec": "1800",
        "build_timeout_sec": "3600",
    }
    result = subprocess.run(
        ["ssh", host, "python3", "-"],
        input=WORKER_CONFIG_PATCH.replace(
            "__UPDATES__", json.dumps({"updates": updates, "force": force})
        ),
        capture_output=True, text=True, timeout=60,
    )
    if result.returncode != 0:
        raise DeployError(f"worker config patch failed on {host}:\n{result.stderr.strip()}")


def restart_worker(host: str, binary: Path, os_name: str) -> None:
    target = f"{host}:.local/bin/nsaas-worker"
    subprocess.run(
        ["ssh", host, "systemctl --user stop nsaas-worker.service 2>/dev/null || true"],
        check=False, capture_output=True,
    )
    _run(["scp", "-q", str(binary), target])
    _run(["ssh", host, "chmod +x ~/.local/bin/nsaas-worker && systemctl --user restart nsaas-worker.service"])


def wait_online(base_url: str, token: str, node_id: str, agent_version: str, timeout: float = 60.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last: dict[str, Any] = {}
    while time.time() < deadline:
        node = node_state(base_url, token, node_id)
        if node:
            last = node
            if node["status"] in {"ONLINE", "PAUSED"} and node["agent_version"] == agent_version:
                return node
        time.sleep(1.0)
    raise DeployError(
        f"node {node_id} did not come back with agent_version {agent_version} "
        f"(last: status={last.get('status')} version={last.get('agent_version')})"
    )


def rolling_update(
    *,
    base_url: str,
    token: str,
    nodes: list[dict[str, Any]],
    binaries: dict[str, Path],
    drain_timeout: float,
    agent_version: str,
    log: Any,
    reset_worker_config: bool = False,
) -> None:
    paused: list[str] = []
    try:
        _rolling_update_inner(
            base_url=base_url, token=token, nodes=nodes, binaries=binaries,
            drain_timeout=drain_timeout, agent_version=agent_version, log=log, paused=paused,
            reset_worker_config=reset_worker_config,
        )
    finally:
        # Never leave a node stuck in PAUSED because a later step failed.
        for node_id in paused:
            try:
                set_state(base_url, token, node_id, "ONLINE")
                log(f"{node_id}: RESUME (rollback after failure)")
            except Exception:
                pass


def _rolling_update_inner(
    *,
    base_url: str,
    token: str,
    nodes: list[dict[str, Any]],
    binaries: dict[str, Path],
    drain_timeout: float,
    agent_version: str,
    log: Any,
    paused: list[str],
    reset_worker_config: bool = False,
) -> None:
    for node in nodes:
        node_id = node["node_id"]
        os_name = node["os"]
        if os_name != "linux":
            log(f"skip {node_id} ({os_name}): handled by `nsaas join` / launchd")
            continue
        binary = binaries.get("linux/" + node["arch"])
        if binary is None:
            log(f"skip {node_id}: no linux/{node['arch']} binary")
            continue

        log(f"{node_id}: PAUSE (stop accepting leases)")
        set_state(base_url, token, node_id, "PAUSED")
        paused.append(node_id)
        remaining = drain(node_id, node_id, drain_timeout)
        if remaining:
            log(f"{node_id}: drain timeout with {remaining} slot(s) still running; continuing")
        else:
            log(f"{node_id}: drained")

        log(f"{node_id}: pushing {binary.name} and restarting")
        ensure_worker_config(node_id, node, force=reset_worker_config)
        restart_worker(node_id, binary, os_name)
        node_after = wait_online(base_url, token, node_id, agent_version)
        log(f"{node_id}: ONLINE (agent {node_after['agent_version']})")

        set_state(base_url, token, node_id, "ONLINE")
        if node_id in paused:
            paused.remove(node_id)
        log(f"{node_id}: RESUME")
