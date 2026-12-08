"""``nsaas`` command line interface (Typer).

The CLI only talks to the Control Plane over ``/api/v1`` and reads
``~/.nsaas/config.yaml`` for ``control_url`` / ``token``.
"""

from __future__ import annotations

import io
import json
import os
import shutil
import sys
import tarfile
import tempfile
import time
import zipfile
from pathlib import Path
from typing import Any

import typer
import zstandard
from adapters.registry import UnknownSimulator, get_adapter
from control_plane.snapshot import (
    MAX_SNAPSHOT_BYTES,
    compute_tree_hash,
    git_metadata,
    pack_snapshot,
    working_diff,
)
from control_plane.spec import MOCK_TREE_HASH, SpecError, expand_params, parse_spec
from rich.console import Console
from rich.table import Table

from cli.client import Api, ApiError, Config

app = typer.Typer(
    help="NSaaS — Network Simulator as a Service CLI",
    no_args_is_help=True,
    add_completion=False,
)
worker_app = typer.Typer(help="Pause/resume workers", no_args_is_help=True)
app.add_typer(worker_app, name="worker")

console = Console(width=None if sys.stdout.isatty() else 200)
TERMINAL_EXP = {"COMPLETED", "FAILED", "CANCELLED"}


def _api() -> Api:
    return Api(Config.load())


def _fail(exc: Exception) -> None:
    console.print(f"[bold red]error:[/bold red] {exc}")
    raise typer.Exit(code=1)


@app.command("nodes")
def nodes_cmd() -> None:
    """Show every registered node with live capacity."""
    with _api() as api:
        try:
            nodes = api.nodes()
        except ApiError as exc:
            _fail(exc)
            return
    table = Table(title="NSaaS cluster nodes", header_style="bold", padding=(0, 1))
    for column in ("node", "roles", "tier", "status", "cpu", "mem GiB", "disk GiB", "fabrics", "hb"):
        table.add_column(column, no_wrap=True)
    for node in nodes:
        status = node["status"]
        colour = {"ONLINE": "green", "PAUSED": "yellow", "OFFLINE": "red"}.get(status, "white")
        mem_free = node["mem_free_mb"] / 1024
        mem_total = node["mem_total_mb"] / 1024
        cpu = f"{node['cpu_free']}/{node['cpu_total']}"
        if node["cpu_reserved"]:
            cpu += f" (+{node['cpu_reserved']} leased)"
        table.add_row(
            node["node_id"],
            ",".join(node["roles"]),
            node["tier"],
            f"[{colour}]{status}[/{colour}]",
            cpu,
            f"{mem_free:.0f}/{mem_total:.0f}",
            f"{node['disk_free_gb']} (floor {node['disk_floor_gb']})",
            " ".join(f"{k}={v}" for k, v in sorted(node["fabrics"].items())),
            f"{node['seconds_since_heartbeat']:.0f}s",
        )
    console.print(table)


@app.command("submit")
def submit_cmd(
    spec: Path = typer.Argument(..., exists=True, readable=True, help="path to exp.yaml"),
    repo: Path = typer.Option(None, "--repo", help="source tree (default: exp.yaml `repo:` or cwd)"),
    stream: str = typer.Option(None, "--stream", help="stream key (default <host>:<git-branch>)"),
    no_cache: bool = typer.Option(False, "--no-cache", help="ignore the run_hash result cache"),
    name: str = typer.Option(None, "--name", help="override experiment name"),
) -> None:
    """Fingerprint the source tree, upload a snapshot and submit the matrix."""
    text = spec.read_text(encoding="utf-8")
    try:
        parsed = parse_spec(text)
        combos = expand_params(parsed)
    except SpecError as exc:
        _fail(exc)
        return
    if not combos:
        _fail(SpecError("experiment expands to zero tasks"))
        return

    tree_hash = MOCK_TREE_HASH
    stream_key = stream or parsed.stream_key
    snapshot_files: list[tuple[str, Path]] = []
    root: Path | None = None
    if parsed.sim_type != "mock":
        root = Path(repo or parsed.repo or Path.cwd()).expanduser().resolve()
        try:
            adapter = get_adapter(parsed.sim_type)
        except UnknownSimulator as exc:
            _fail(exc)
            return
        try:
            with console.status(f"fingerprinting {root} ..."):
                tree_hash, snapshot_files = compute_tree_hash(root, adapter.fingerprint_rules())
        except OSError as exc:
            _fail(exc)
            return
        git = git_metadata(root)
        stream_key = stream or f"{os.uname().nodename}:{git.get('git_branch') or 'nogit'}"

    console.print(
        f"[cyan]{parsed.name}[/cyan]: {len(combos)} task(s), sim=[bold]{parsed.sim_type}[/bold], "
        f"seed={parsed.seed}, stream={stream_key}"
    )
    if root is not None:
        console.print(f"tree_hash=[bold]{tree_hash[:16]}[/bold]… ({len(snapshot_files)} source files)")

    with _api() as api:
        if root is not None:
            try:
                _ensure_snapshot(api, tree_hash, root, snapshot_files, parsed, stream_key)
            except (ApiError, OSError) as exc:
                _fail(exc)
                return
        try:
            result = api.submit(
                text,
                name=name,
                tree_hash=tree_hash if root is not None else None,
                stream_key=stream_key,
                no_cache=no_cache,
            )
        except ApiError as exc:
            _fail(exc)
            return
    pending = result["groups_pending"]
    cached = result["group_count"] - pending
    suffix = f" ({cached} cached by run_hash)" if cached else ""
    console.print(
        f"submitted [bold green]{result['exp_id']}[/bold green] ({pending} groups pending{suffix})"
    )


def _ensure_snapshot(
    api: Api,
    tree_hash: str,
    root: Path,
    files: list[tuple[str, Path]],
    parsed: Any,
    stream_key: str,
) -> None:
    check = api.check_snapshot(tree_hash)
    if check.get("exists"):
        console.print(f"snapshot {tree_hash[:12]} already on the cluster — upload skipped")
        return
    tmp_dir = Path(tempfile.mkdtemp(prefix="nsaas-snap-"))
    archive = tmp_dir / f"{tree_hash}.tar.zst"
    try:
        size = pack_snapshot(files, archive)
        if size > MAX_SNAPSHOT_BYTES:
            raise ApiError(0, f"snapshot is {size / 1024**2:.0f} MiB; check the fingerprint excludes")
        git = git_metadata(root)
        api.upload_snapshot(
            archive,
            {
                "tree_hash": tree_hash,
                "repo_id": parsed.name,
                "sim_type": parsed.sim_type,
                "stream_key": stream_key,
                "origin_host": os.uname().nodename,
                "origin_path": str(root),
                **{k: v for k, v in git.items() if v},
            },
        )
        console.print(
            f"uploaded snapshot {tree_hash[:12]} ({size / 1024:.0f} KiB zstd, {len(files)} files)"
        )
        patch = working_diff(root)
        if patch:
            api.upload_patch(tree_hash, patch)
            console.print(f"uploaded dirty patch ({len(patch) / 1024:.0f} KiB)")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _experiment_table(exp: dict[str, Any]) -> Table:
    counts = exp.get("counts") or {}
    table = Table(
        title=f"{exp['name']}  [{exp['exp_id']}]  status={exp['status']}  "
        + " ".join(f"{k}={v}" for k, v in sorted(counts.items())),
        header_style="bold",
    )
    table.add_column("group")
    table.add_column("status")
    table.add_column("params")
    table.add_column("node(s)")
    table.add_column("exit")
    table.add_column("retry")
    for group in exp["groups"]:
        slots = group.get("slots") or []
        nodes = ",".join(sorted({s["node_id"] or "-" for s in slots})) or "-"
        exits = ",".join(str(s["exit_code"]) if s["exit_code"] is not None else "-" for s in slots)
        params = group["params"]
        summary = " ".join(f"{k}={v}" for k, v in params.items() if k in {"tag", "sleep_sec", "fail"})
        colour = {
            "SUCCEEDED": "green",
            "FAILED": "red",
            "RUNNING": "cyan",
            "PENDING": "yellow",
            "LEASING": "yellow",
            "CANCELLED": "magenta",
            "CACHED": "blue",
        }.get(group["status"], "white")
        table.add_row(
            group["group_id"][-8:],
            f"[{colour}]{group['status']}[/{colour}]",
            summary,
            nodes,
            exits,
            f"{group['retry_count']}/{group['max_retries']}",
        )
    return table


@app.command("status")
def status_cmd(exp_id: str = typer.Argument(...)) -> None:
    """Show per-group status for an experiment."""
    with _api() as api:
        try:
            exp = api.experiment(exp_id)
        except ApiError as exc:
            _fail(exc)
            return
    console.print(_experiment_table(exp))


@app.command("watch")
def watch_cmd(
    exp_id: str = typer.Argument(...),
    interval: float = typer.Option(2.0, "--interval", min=0.5),
) -> None:
    """Poll an experiment until it reaches a terminal state."""
    started = time.time()
    with _api() as api:
        while True:
            try:
                exp = api.experiment(exp_id)
            except ApiError as exc:
                _fail(exc)
                return
            console.clear()
            console.print(_experiment_table(exp))
            if exp["status"] in TERMINAL_EXP:
                break
            time.sleep(interval)
    console.print(f"finished in {time.time() - started:.1f}s")


@app.command("logs")
def logs_cmd(
    slot_id: str = typer.Argument(...),
    stream: str = typer.Option("stdout", "--stream", help="stdout|stderr"),
    tail: int = typer.Option(200, "--tail", min=0),
) -> None:
    """Print a slot's captured output."""
    with _api() as api:
        try:
            console.print(api.logs(slot_id, stream=stream, tail=tail), highlight=False, markup=False)
        except ApiError as exc:
            _fail(exc)


@app.command("cancel")
def cancel_cmd(exp_id: str = typer.Argument(...)) -> None:
    """Cancel pending groups and abort running slots (process groups are killed)."""
    with _api() as api:
        try:
            result = api.cancel(exp_id)
        except ApiError as exc:
            _fail(exc)
            return
    console.print(f"cancelled {result['cancelled_groups']} group(s) in {exp_id}")


@app.command("pull")
def pull_cmd(
    exp_id: str = typer.Argument(...),
    out: Path = typer.Option(Path("nsaas-results"), "--out", "-o", help="output directory"),
) -> None:
    """Download aggregated metrics and all slot archives."""
    with _api() as api:
        try:
            payload = api.download(exp_id)
        except ApiError as exc:
            _fail(exc)
            return
    dest = out.expanduser() / exp_id
    dest.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        for member in zf.namelist():
            target = (dest / member).resolve()
            if not str(target).startswith(str(dest.resolve())):
                raise typer.BadParameter(f"unsafe archive member: {member}")
        zf.extractall(dest)

    extracted = 0
    for archive in sorted(dest.glob("slots/*/result.tar.zst")):
        _extract_tar_zst(archive, archive.parent)
        extracted += 1
    summary = json.loads((dest / "summary.json").read_text(encoding="utf-8"))
    console.print(
        f"pulled [bold]{exp_id}[/bold] -> {dest}  "
        f"({len(summary['groups'])} groups, {extracted} slot archive(s) unpacked)"
    )
    console.print(f"summary: {dest / 'summary.json'}   metrics: {dest / 'metrics.csv'}")


@worker_app.command("pause")
def worker_pause(node: str = typer.Option(None, "--node", help="node_id (defaults to config.node_id)")) -> None:
    """Stop accepting new leases on a worker (running slots drain naturally)."""
    _set_state(node, "PAUSED")


@worker_app.command("resume")
def worker_resume(node: str = typer.Option(None, "--node", help="node_id (defaults to config.node_id)")) -> None:
    """Resume accepting leases on a worker."""
    _set_state(node, "ONLINE")


def _set_state(node: str | None, state: str) -> None:
    config = Config.load()
    node_id = node or config.node_id
    if not node_id:
        _fail(ValueError("no --node given and no node_id in ~/.nsaas/config.yaml"))
        return
    with Api(config) as api:
        try:
            info = api.set_node_state(node_id, state)
        except ApiError as exc:
            _fail(exc)
            return
    console.print(f"{node_id} -> [bold]{info['status']}[/bold]")


def _extract_tar_zst(archive: Path, dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    root = dest.resolve()
    with archive.open("rb") as raw:
        dctx = zstandard.ZstdDecompressor()
        with dctx.stream_reader(raw) as reader:
            with tarfile.open(fileobj=reader, mode="r|") as tar:
                for member in tar:
                    target = (root / member.name).resolve()
                    if not str(target).startswith(str(root) + os.sep) and target != root:
                        raise typer.BadParameter(f"unsafe tar member: {member.name}")
                    tar.extract(member, dest, filter="data")


if __name__ == "__main__":
    app()
