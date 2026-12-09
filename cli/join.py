"""``nsaas join`` — one-command node enrolment (dev and/or worker)."""

from __future__ import annotations

import os
import platform
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import yaml

CONFIG_PATH = Path("~/.nsaas/config.yaml").expanduser()
# Canonical worker config path (matches the Go worker default and the
# deploy config patch): ~/.config/nsaas/worker.yaml
WORKER_CONFIG = Path("~/.config/nsaas/worker.yaml").expanduser()
LEGACY_WORKER_CONFIG = Path("~/.local/nsaas/worker.yaml").expanduser()
WORKER_BIN = Path("~/.local/bin/nsaas-worker").expanduser()

SYSTEMD_DIR = Path("~/.config/systemd/user").expanduser()
SYSTEMD_UNIT = SYSTEMD_DIR / "nsaas-worker.service"
LAUNCHD_DIR = Path("~/Library/LaunchAgents").expanduser()
LAUNCHD_PLIST = LAUNCHD_DIR / "com.nsaas.worker.plist"


def detect_os() -> str:
    return "darwin" if sys.platform == "darwin" else "linux"


def detect_arch() -> str:
    machine = platform.machine().lower()
    if machine in {"x86_64", "amd64"}:
        return "amd64"
    if machine in {"arm64", "aarch64"}:
        return "arm64"
    return machine


def detect_libc_sig() -> str:
    if detect_os() == "darwin":
        return "darwin"
    try:
        out = subprocess.run(["ldd", "--version"], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return "linux-unknown"
    for line in out.splitlines():
        fields = line.split()
        if fields and "." in fields[-1]:
            return f"glibc-{fields[-1]}"
    return "linux-unknown"


def detect_fabrics(explicit: list[str] | None) -> dict[str, str]:
    if explicit:
        fabrics: dict[str, str] = {}
        for item in explicit:
            if "=" not in item:
                raise ValueError(f"--fabric must be name=ip, got {item!r}")
            name, value = item.split("=", 1)
            fabrics[name.strip()] = value.strip()
        return fabrics

    # Auto-detect: prefer a Tailscale CGNAT address, then a private LAN one.
    candidates: list[str] = []
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            candidates.append(info[4][0])
    except OSError:
        pass
    if not candidates:
        candidates = ["127.0.0.1"]
    for addr in candidates:
        octets = addr.split(".")
        if octets[0] == "100" and 64 <= int(octets[1]) <= 127:
            return {"tailscale": addr}
    for addr in candidates:
        if addr.startswith(("10.", "192.168.", "172.")):
            return {"lan": addr}
    return {"loopback": candidates[0]}


def write_cli_config(control: str, token: str, node_id: str | None) -> Path:
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {"control_url": control.rstrip("/"), "token": token}
    if node_id:
        payload["node_id"] = node_id
    CONFIG_PATH.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    CONFIG_PATH.chmod(0o600)
    return CONFIG_PATH


def check_connectivity(control: str, token: str) -> list[dict[str, Any]]:
    with httpx.Client(base_url=control.rstrip("/"), timeout=10.0) as client:
        health = client.get("/healthz")
        health.raise_for_status()
        nodes = client.get(
            "/api/v1/cluster/nodes", headers={"Authorization": f"Bearer {token}"}
        )
        nodes.raise_for_status()
        return list(nodes.json())


def download_worker_binary(control: str, token: str, os_name: str, arch: str, dest: Path) -> Path:
    url = f"{control.rstrip('/')}/api/v1/cluster/worker-binary"
    with httpx.Client(timeout=120.0) as client:
        response = client.get(
            url,
            params={"os": os_name, "arch": arch},
            headers={"Authorization": f"Bearer {token}"},
        )
        if response.status_code == 404:
            raise RuntimeError(
                f"control plane has no {os_name}/{arch} worker binary; "
                "build one with `nsaas cluster deploy` or pass --binary"
            )
        response.raise_for_status()
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(response.content)
    dest.chmod(0o755)
    return dest


def write_worker_config(
    *,
    node_id: str,
    control: str,
    token: str,
    tier: str,
    fabrics: dict[str, str],
    simulators: list[str],
    reserve_cpu: int,
    reserve_mem: int,
    disk_floor: int,
    nice: int,
    max_build_streams: int,
    max_cached_artifacts: int,
) -> Path:
    WORKER_CONFIG.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "node_id": node_id,
        "control_url": control.rstrip("/"),
        "token": token,
        "tier": tier,
        "roles": ["worker"],
        "fabrics": fabrics,
        "simulators": simulators,
        "work_dir": "~/.local/nsaas/work",
        "reserve_cpu": reserve_cpu,
        "reserve_mem_mb": reserve_mem,
        "disk_floor_gb": disk_floor,
        "nice_level": nice,
        "control_port": 8099,
        "heartbeat_sec": 5,
        "poll_wait_sec": 20,
        "max_build_streams": max_build_streams,
        "build_lock_wait_sec": 1800,
        "build_timeout_sec": 3600,
        "max_cached_artifacts": max_cached_artifacts,
        "keep_failed_slots": 5,
    }
    WORKER_CONFIG.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    WORKER_CONFIG.chmod(0o600)
    return WORKER_CONFIG


def service_command(os_name: str) -> list[str]:
    return ["systemctl", "--user"] if os_name == "linux" else ["launchctl"]


def write_systemd_unit(binary: Path, config: Path) -> Path:
    """Render the user unit (no systemctl calls — testable in isolation)."""
    SYSTEMD_DIR.mkdir(parents=True, exist_ok=True)
    SYSTEMD_UNIT.write_text(
        f"""[Unit]
Description=NSaaS Worker
After=network-online.target

[Service]
Type=simple
ExecStart={binary} --config {config}
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
""",
        encoding="utf-8",
    )
    return SYSTEMD_UNIT


def install_service(os_name: str, binary: Path, config: Path) -> Path:
    if os_name == "linux":
        unit = write_systemd_unit(binary, config)
        subprocess.run(["systemctl", "--user", "daemon-reload"], check=False)
        subprocess.run(["systemctl", "--user", "enable", "nsaas-worker.service"], check=False)
        subprocess.run(["systemctl", "--user", "restart", "nsaas-worker.service"], check=True)
        return unit

    LAUNCHD_DIR.mkdir(parents=True, exist_ok=True)
    log_dir = Path("~/.local/nsaas/logs").expanduser()
    log_dir.mkdir(parents=True, exist_ok=True)
    LAUNCHD_PLIST.write_text(
        f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.nsaas.worker</string>
  <key>ProgramArguments</key>
  <array>
    <string>{binary}</string>
    <string>--config</string>
    <string>{config}</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>{log_dir / 'worker.out.log'}</string>
  <key>StandardErrorPath</key><string>{log_dir / 'worker.err.log'}</string>
</dict>
</plist>
""",
        encoding="utf-8",
    )
    uid = os.getuid()
    domain = f"gui/{uid}"
    target = f"{domain}/com.nsaas.worker"
    subprocess.run(["launchctl", "bootout", target], check=False, capture_output=True)
    time.sleep(0.5)
    result = subprocess.run(
        ["launchctl", "bootstrap", domain, str(LAUNCHD_PLIST)],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        # Already loaded (re-join): restart in place so the new config is read.
        kick = subprocess.run(
            ["launchctl", "kickstart", "-k", target], capture_output=True, text=True
        )
        if kick.returncode != 0:
            raise subprocess.CalledProcessError(
                result.returncode, result.args, output=result.stdout, stderr=result.stderr
            )
    subprocess.run(["launchctl", "enable", target], check=False)
    return LAUNCHD_PLIST


def uninstall_service() -> list[str]:
    removed: list[str] = []
    if SYSTEMD_UNIT.exists():
        subprocess.run(["systemctl", "--user", "disable", "--now", "nsaas-worker.service"], check=False)
        if SYSTEMD_UNIT.exists():
            SYSTEMD_UNIT.unlink()
            removed.append(str(SYSTEMD_UNIT))
        subprocess.run(["systemctl", "--user", "daemon-reload"], check=False)
    if LAUNCHD_PLIST.exists():
        uid = os.getuid()
        subprocess.run(["launchctl", "bootout", f"gui/{uid}/com.nsaas.worker"], check=False,
                       capture_output=True)
        LAUNCHD_PLIST.unlink()
        removed.append(str(LAUNCHD_PLIST))
    return removed


def wait_for_registration(control: str, token: str, node_id: str, timeout: float = 30.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last: dict[str, Any] = {}
    with httpx.Client(base_url=control.rstrip("/"), timeout=10.0) as client:
        headers = {"Authorization": f"Bearer {token}"}
        while time.time() < deadline:
            try:
                nodes = client.get("/api/v1/cluster/nodes", headers=headers).json()
            except httpx.HTTPError:
                nodes = []
            for node in nodes:
                if node["node_id"] == node_id and node["status"] in {"ONLINE", "PAUSED"}:
                    return node
                if node["node_id"] == node_id:
                    last = node
            time.sleep(1.0)
    return last


def ensure_binary(binary: Path | None, control: str, token: str, os_name: str, arch: str) -> Path:
    if binary is not None:
        dest = WORKER_BIN
        dest.parent.mkdir(parents=True, exist_ok=True)
        if Path(binary).resolve() != dest.resolve():
            shutil.copy2(binary, dest)
        dest.chmod(0o755)
        return dest
    return download_worker_binary(control, token, os_name, arch, WORKER_BIN)
