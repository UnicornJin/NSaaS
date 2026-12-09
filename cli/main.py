"""``nsaas`` command line interface (Typer).

The CLI only talks to the Control Plane over ``/api/v1`` and reads
``~/.nsaas/config.yaml`` for ``control_url`` / ``token``.
"""

from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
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
from control_plane.models import FingerprintSpec
from control_plane.snapshot import (
    MAX_SNAPSHOT_BYTES,
    compute_repo_id,
    compute_tree_hash,
    git_metadata,
    pack_snapshot,
    working_diff,
)
from control_plane.spec import MOCK_TREE_HASH, SpecError, expand_params, parse_spec
from rich.console import Console
from rich.table import Table

from cli.client import Api, ApiError, Config
from cli.insight import elapsed_seconds, filter_experiments, progress_counts

app = typer.Typer(
    help="NSaaS — Network Simulator as a Service CLI",
    no_args_is_help=True,
    add_completion=False,
)
worker_app = typer.Typer(help="Pause/resume/install workers", no_args_is_help=True)
cluster_app = typer.Typer(help="Cluster management", no_args_is_help=True)
app.add_typer(worker_app, name="worker")
app.add_typer(cluster_app, name="cluster")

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


@app.command("ls")
def ls_cmd(
    mine: bool = typer.Option(False, "--mine", help="only experiments submitted from this host"),
    host: str = typer.Option(None, "--host", help="filter by origin_host"),
    sim: str = typer.Option(None, "--sim", help="filter by sim_type"),
    status: str = typer.Option(None, "--status", help="filter by experiment status"),
    limit: int = typer.Option(20, "--limit", min=1, max=500),
) -> None:
    """List recent experiments (compact, multi-seat friendly)."""
    with _api() as api:
        try:
            # Fetch a wider window when filtering client-side.
            fetch = 500 if (mine or host or sim or status) else limit
            experiments = api.experiments(limit=fetch)
        except ApiError as exc:
            _fail(exc)
            return

    local_host = os.uname().nodename
    rows = filter_experiments(
        experiments,
        mine=local_host if mine else None,
        host=host,
        sim=sim,
        status=status,
        limit=limit,
    )
    table = Table(title=f"NSaaS experiments ({len(rows)})", header_style="bold", padding=(0, 1))
    for column in ("exp", "name", "sim", "origin", "stream", "status", "progress", "elapsed"):
        table.add_column(column, no_wrap=True)
    now = time.time()
    for exp in rows:
        counts = progress_counts(exp.get("counts") or {})
        colour = {
            "COMPLETED": "green",
            "FAILED": "red",
            "RUNNING": "cyan",
            "CANCELLED": "magenta",
        }.get(exp.get("status", ""), "yellow")
        progress = (
            f"{counts['done']}/{counts['cached']}/{counts['failed']}/{counts['total']}"
        )
        table.add_row(
            exp["exp_id"][-10:],
            exp.get("name", "")[:28],
            exp.get("sim_type", ""),
            exp.get("origin_host") or exp.get("created_by_host") or "-",
            (exp.get("stream_key") or "")[:26],
            f"[{colour}]{exp.get('status')}[/{colour}]",
            progress,
            _fmt_duration(elapsed_seconds(exp, now)),
        )
    console.print(table)


@app.command("doctor")
def doctor_cmd() -> None:
    """Local self-check: config, control plane, git sync, disk, worker service."""
    from cli import insight
    from cli.client import CONFIG_PATH
    from cli.deploy import repo_root as deploy_root
    from cli.join import LEGACY_WORKER_CONFIG, WORKER_CONFIG, detect_os

    cfg = Config.load()
    report = insight.DoctorReport()
    report.checks.append(insight.check_config(CONFIG_PATH))

    cp, version = insight.check_control_plane(cfg.control_url, cfg.token)
    report.checks.append(cp)
    if version:
        root = deploy_root()
        local = insight.git_head(root)
        deployed = str(version.get("deployed_commit", ""))
        relation = insight.commit_relation(local, deployed, root)
        ok = relation in {"same", "ahead"}
        hint = {"behind": "git pull (this checkout is older)", "diverged": "rebase onto origin/main"}.get(relation, "")
        report.add(
            "repo",
            ok,
            f"local {(local or '?')[:7]} vs deployed {deployed[:7]} ({relation})",
            hint,
        )

    report.checks.append(insight.check_disk(Path.home() / ".local" / "nsaas"))
    worker_config = insight.resolve_worker_config(WORKER_CONFIG, LEGACY_WORKER_CONFIG)
    if worker_config is not None:
        report.checks.append(insight.check_worker(worker_config, detect_os()))
    else:
        report.add("worker", True, "not a worker on this host")

    table = Table(title="nsaas doctor", header_style="bold", padding=(0, 1))
    table.add_column("check", no_wrap=True)
    table.add_column("result", no_wrap=True)
    table.add_column("detail")
    for check in report.checks:
        table.add_row(
            check.name,
            "[green]ok[/green]" if check.ok else "[red]FAIL[/red]",
            check.detail + (f"  [dim]({check.hint})[/dim]" if check.hint else ""),
        )
    console.print(table)
    if not report.ok:
        raise typer.Exit(code=1)


def _fmt_duration(seconds: float) -> str:
    total = int(max(0.0, seconds))
    if total < 60:
        return f"{total}s"
    minutes, sec = divmod(total, 60)
    if minutes < 60:
        return f"{minutes}m{sec:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m"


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
    repo_id = parsed.repo_id
    if parsed.sim_type != "mock":
        root = Path(repo or parsed.repo or Path.cwd()).expanduser().resolve()
        try:
            adapter = get_adapter(parsed.sim_type)
        except UnknownSimulator as exc:
            _fail(exc)
            return
        fingerprint = adapter.fingerprint_rules()
        if parsed.fingerprint_exclude:
            fingerprint = FingerprintSpec(
                include=list(fingerprint.include),
                exclude=[*fingerprint.exclude, *parsed.fingerprint_exclude],
            )
        try:
            with console.status(f"fingerprinting {root} ..."):
                tree_hash, snapshot_files = compute_tree_hash(root, fingerprint)
        except OSError as exc:
            _fail(exc)
            return
        git = git_metadata(root)
        stream_key = stream or f"{os.uname().nodename}:{git.get('git_branch') or 'nogit'}"
        repo_id = compute_repo_id(root, parsed.repo_id)

    console.print(
        f"[cyan]{parsed.name}[/cyan]: {len(combos)} task(s), sim=[bold]{parsed.sim_type}[/bold], "
        f"seed={parsed.seed}, stream={stream_key}"
    )
    if root is not None:
        console.print(f"tree_hash=[bold]{tree_hash[:16]}[/bold]… ({len(snapshot_files)} source files)")
        console.print(f"repo_id=[bold]{repo_id}[/bold]")

    with _api() as api:
        if root is not None:
            try:
                _ensure_snapshot(api, tree_hash, root, snapshot_files, parsed, stream_key, repo_id)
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
    repo_id: str,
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
                "repo_id": repo_id,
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
    table = _experiment_table(exp)
    console.print(table)
    _print_build_hints(exp)


def _print_build_hints(exp: dict[str, Any]) -> None:
    hints = []
    for group in exp.get("groups", []):
        metrics = group.get("metrics") or {}
        if group.get("build_hash") and metrics.get("build_failed"):
            hints.append(group["build_hash"])
    if hints:
        console.print("[dim]failed builds (compile logs):[/dim]")
        for build_hash in sorted(set(hints)):
            console.print(f"  nsaas logs --build {build_hash}")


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
    slot_id: str = typer.Argument(None, help="slot id (omit with --build)"),
    stream: str = typer.Option("stdout", "--stream", help="stdout|stderr"),
    tail: int = typer.Option(200, "--tail", min=0),
    follow: bool = typer.Option(False, "--follow", "-f", help="stream until the slot finishes"),
    build: str = typer.Option(None, "--build", help="show a builder_distribute compile log"),
) -> None:
    """Print (or stream) a slot's output, or a build log."""
    with _api() as api:
        if build:
            try:
                sys.stdout.write(api.build_log(build))
            except ApiError as exc:
                _fail(exc)
            return
        if not slot_id:
            _fail(ValueError("provide a slot id or --build <build_hash>"))
            return
        if not follow:
            try:
                console.print(api.logs(slot_id, stream=stream, tail=tail), highlight=False, markup=False)
            except ApiError as exc:
                _fail(exc)
            return
        _follow_logs(api, slot_id, stream)


def _follow_logs(api: Api, slot_id: str, stream: str) -> None:
    terminal = {"SUCCEEDED", "FAILED", "ABORTED", "CANCELLED"}
    offset = 0
    while True:
        try:
            payload = api.log_chunk(slot_id, stream, offset)
        except ApiError as exc:
            _fail(exc)
            return
        data = payload.get("data") or ""
        offset = int(payload.get("next_offset", offset))
        if data:
            sys.stdout.write(data)
            sys.stdout.flush()
        status = payload.get("status", "UNKNOWN")
        if status in terminal:
            # One extra poll catches bytes written between the last chunk and
            # the terminal event.
            try:
                tail_payload = api.log_chunk(slot_id, stream, offset)
            except ApiError:
                tail_payload = {"data": "", "next_offset": offset}
            if tail_payload.get("data"):
                sys.stdout.write(tail_payload["data"])
                sys.stdout.flush()
            console.print(f"\n[dim]-- {slot_id} {status} --[/dim]")
            return
        time.sleep(0.5)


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
    parquet_path = _write_parquet(summary, dest / "metrics.parquet")
    console.print(
        f"pulled [bold]{exp_id}[/bold] -> {dest}  "
        f"({len(summary['groups'])} groups, {extracted} slot archive(s) unpacked)"
    )
    console.print(
        f"summary: {dest / 'summary.json'}   metrics: {dest / 'metrics.csv'}"
        f"   parquet: {parquet_path}"
    )


def _flatten(value: Any) -> Any:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, sort_keys=True)
    return value


def _write_parquet(summary: dict[str, Any], dest: Path) -> Path:
    """Flat wide table: one row per slot, params/metrics exploded into columns."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows: list[dict[str, Any]] = []
    for group in summary.get("groups", []):
        slots = group.get("slots") or []
        slot_metrics = (group.get("metrics") or {}).get("slots", {})
        nodes = ",".join(sorted({str(s["node_id"]) for s in slots if s.get("node_id")}))
        for slot in slots:
            metrics = slot_metrics.get(str(slot.get("rank")), {}) or {}
            row: dict[str, Any] = {
                "exp_id": summary.get("exp_id"),
                "name": summary.get("name"),
                "sim_type": summary.get("sim_type"),
                "group_id": group.get("group_id"),
                "status": group.get("status"),
                "cached_from_id": group.get("cached_from_id"),
                "seed": group.get("seed"),
                "tree_hash": summary.get("tree_hash"),
                "stream_key": summary.get("stream_key"),
                "git_commit": summary.get("git_commit"),
                "origin_host": summary.get("origin_host"),
                "slot_id": slot.get("slot_id"),
                "rank": slot.get("rank"),
                "node_id": slot.get("node_id"),
                "slot_status": slot.get("status"),
                "exit_code": slot.get("exit_code"),
                "duration_sec": metrics.get("duration_sec"),
                "nodes": nodes,
            }
            for key, value in (group.get("params") or {}).items():
                row[f"param_{key}"] = _flatten(value)
            for key, value in metrics.items():
                if key == "slots":
                    continue
                row[f"metric_{key}"] = _flatten(value)
            rows.append(row)

    dest.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        rows = [{"exp_id": summary.get("exp_id"), "status": "EMPTY"}]
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, dest)
    return dest


@app.command("gc")
def gc_cmd(
    dry_run: bool = typer.Option(False, "--dry-run", help="report what would be deleted"),
    keep_days: float = typer.Option(None, "--keep-days", help="retention window (default from cluster)"),
    floor_gb: float = typer.Option(None, "--floor-gb", help="evict oldest until this much free space"),
) -> None:
    """Collect garbage from the Control Plane object store (LRU + watermark)."""
    with _api() as api:
        try:
            stats = api.gc(dry_run=dry_run, keep_days=keep_days, floor_gb=floor_gb)
        except ApiError as exc:
            _fail(exc)
            return
    mode = "[yellow]dry-run[/yellow]" if stats["dry_run"] else "[green]deleted[/green]"
    console.print(
        f"{mode} ({stats['triggered_by']}): "
        f"free {stats['free_gb_before']} -> {stats['free_gb_after']} GiB, "
        f"freed {stats['megabytes_freed']} MiB"
    )
    table = Table(header_style="bold")
    table.add_column("kind")
    table.add_column("count")
    table.add_column("ids / kept")
    table.add_row("snapshots", str(len(stats["snapshots_deleted"])), ", ".join(s[:12] for s in stats["snapshots_deleted"]) or "-")
    table.add_row("artifacts", str(len(stats["artifacts_deleted"])), ", ".join(a[:12] for a in stats["artifacts_deleted"]) or "-")
    table.add_row("protected", f"{stats['protected_snapshots']} snap / {stats['protected_artifacts']} art", "live experiments & BUILDING")
    table.add_row("retained", f"{stats['snapshots_kept']} snap / {stats['artifacts_kept']} art", f"keep_days={stats['keep_days']}")
    console.print(table)


@app.command("join")
def join_cmd(
    control: str = typer.Option(..., "--control", help="http://<control-host>:8080"),
    token: str = typer.Option(..., "--token"),
    role: str = typer.Option("dev", "--role", help="dev or dev,worker"),
    tier: str = typer.Option("ephemeral", "--tier", help="stable|ephemeral"),
    fabric: list[str] = typer.Option(None, "--fabric", help="name=ip (repeatable)"),
    reserve_cpu: int = typer.Option(0, "--reserve-cpu"),
    reserve_mem: int = typer.Option(0, "--reserve-mem", help="MiB"),
    disk_floor: int = typer.Option(50, "--disk-floor", help="GiB"),
    nice: int = typer.Option(0, "--nice"),
    max_build_streams: int = typer.Option(3, "--max-build-streams"),
    max_cached_artifacts: int = typer.Option(3, "--max-cached-artifacts"),
    simulators: str = typer.Option("mock", "--simulators", help="comma separated"),
    binary: Path = typer.Option(None, "--binary", help="local worker binary (else download)"),
    node_id: str = typer.Option(None, "--node-id"),
    no_service: bool = typer.Option(False, "--no-service", help="write config only"),
) -> None:
    """Enrol this machine as a dev and/or worker node."""
    from cli.join import (
        check_connectivity,
        detect_arch,
        detect_fabrics,
        detect_libc_sig,
        detect_os,
        ensure_binary,
        install_service,
        wait_for_registration,
        write_cli_config,
        write_worker_config,
    )

    roles = [r.strip() for r in role.split(",") if r.strip()]
    if "dev" not in roles:
        roles.insert(0, "dev")
    os_name, arch = detect_os(), detect_arch()
    local_node = node_id or os.uname().nodename.split(".")[0]

    console.print(f"joining [bold]{control}[/bold] as {','.join(roles)} ({os_name}/{arch})")
    try:
        nodes = check_connectivity(control, token)
        _ = nodes
    except Exception as exc:
        _fail(ValueError(f"cannot reach control plane: {exc}"))
        return

    cfg_path = write_cli_config(control, token, local_node if "worker" in roles else None)
    console.print(f"wrote {cfg_path}")

    if "worker" not in roles:
        console.print("[green]dev node enrolled[/green] (no worker service installed)")
        return

    try:
        fabrics = detect_fabrics(fabric)
    except ValueError as exc:
        _fail(exc)
        return
    worker_cfg = write_worker_config(
        node_id=local_node,
        control=control,
        token=token,
        tier=tier,
        fabrics=fabrics,
        simulators=[s.strip() for s in simulators.split(",") if s.strip()],
        reserve_cpu=reserve_cpu,
        reserve_mem=reserve_mem,
        disk_floor=disk_floor,
        nice=nice,
        max_build_streams=max_build_streams,
        max_cached_artifacts=max_cached_artifacts,
    )
    console.print(f"wrote {worker_cfg}  (tier={tier}, fabrics={fabrics}, libc={detect_libc_sig()})")

    if no_service:
        console.print("[yellow]--no-service[/yellow]: worker binary/config written but no service installed")
        return

    try:
        worker_bin = ensure_binary(binary, control, token, os_name, arch)
    except Exception as exc:
        _fail(ValueError(f"cannot obtain worker binary: {exc}"))
        return
    console.print(f"worker binary: {worker_bin}")

    try:
        unit = install_service(os_name, worker_bin, worker_cfg)
    except subprocess.CalledProcessError as exc:
        _fail(ValueError(f"service installation failed: {exc}"))
        return
    console.print(f"service installed: {unit}")

    node = wait_for_registration(control, token, local_node)
    if node:
        console.print(
            f"[green]{local_node} registered[/green]: status={node['status']} "
            f"tier={node['tier']} arch={node['arch']}"
        )
    else:
        console.print(f"[yellow]warning[/yellow]: {local_node} not visible yet; check service logs")


@cluster_app.command("deploy")
def cluster_deploy_cmd(
    force: bool = typer.Option(False, "--force", help="skip the fast-forward guard"),
    allow_dirty: bool = typer.Option(False, "--allow-dirty", help="allow uncommitted changes"),
    drain_timeout: float = typer.Option(30.0, "--drain-timeout"),
    control_host: str = typer.Option(
        os.environ.get("NSAAS_CONTROL_HOST", "control-host"), "--control-host",
        help="SSH host of the control plane (env NSAAS_CONTROL_HOST)",
    ),
    remote_dir: str = typer.Option("nsaas", "--remote-dir"),
    dry_run: bool = typer.Option(False, "--dry-run", help="run the guards and print the plan"),
    repo_root: Path = typer.Option(None, "--repo-root", help="git worktree to deploy (default: this checkout)"),
    reset_worker_config: bool = typer.Option(
        False, "--reset-worker-config", help="overwrite worker.yaml policy keys (default: only add missing ones)"
    ),
    rebuild_worker: bool = typer.Option(
        False, "--rebuild-worker", help="force Go cross-compile + worker roll even if worker/ is unchanged"
    ),
) -> None:
    """Guarded rolling deployment of the control plane and all workers."""
    from cli import deploy as dep

    cfg = Config.load()
    root = Path(repo_root).expanduser().resolve() if repo_root else dep.repo_root()
    head = dep.current_commit(root)
    with Api(cfg) as api:
        try:
            version = api.version()
        except ApiError as exc:
            _fail(exc)
            return
        try:
            warnings = dep.guard(
                deployed_commit=str(version.get("deployed_commit", "")),
                head=head,
                root=root,
                force=force,
                allow_dirty=allow_dirty,
            )
        except dep.DeployError as exc:
            _fail(exc)
            return
        for warning in warnings:
            console.print(f"[yellow]warning[/yellow]: {warning}")
        console.print(
            f"deployed=[bold]{str(version.get('deployed_commit'))[:7]}[/bold] "
            f"local=[bold]{dep.short(head)}[/bold]"
        )

        nodes = api.nodes()
        targets = sorted({(n["os"], n["arch"]) for n in nodes} | {("linux", "amd64"), ("darwin", "arm64")})
        console.print(f"targets: {', '.join(f'{o}/{a}' for o, a in targets)}; nodes: {len(nodes)}")

        # What changed since the currently deployed commit decides whether the
        # Go worker has to be rebuilt and rolled.
        previous = str(version.get("deployed_commit", ""))
        try:
            changed = dep.changed_paths(root, previous, head)
        except dep.DeployError as exc:
            _fail(exc)
            return

        if dry_run:
            try:
                available = api.worker_binaries()
            except ApiError:
                available = []  # CP predates the endpoint; assume a rebuild is due
            rebuild, reason = dep.should_rebuild_worker(changed, available, force=rebuild_worker)
            console.print(f"worker rebuild: [bold]{'yes' if rebuild else 'no'}[/bold] ({reason})")
            console.print("[yellow]dry-run[/yellow]: guards passed; nothing deployed")
            return

        try:
            console.print(f"syncing sources to {control_host}:~/{remote_dir}")
            dep.sync_sources(root, control_host, remote_dir)
            dep.update_control_plane(control_host, remote_dir, head, cfg.token)
            health = dep.wait_healthz(control_host)
            console.print(f"control plane healthy: {health.get('deployed_commit', '')[:7]}")
        except dep.DeployError as exc:
            _fail(exc)
            return

        try:
            available = api.worker_binaries()
        except ApiError as exc:
            _fail(exc)
            return
        rebuild, reason = dep.should_rebuild_worker(changed, available, force=rebuild_worker)
        console.print(f"worker rebuild: [bold]{'yes' if rebuild else 'no'}[/bold] ({reason})")

        if not rebuild:
            console.print("  workers left untouched (control-plane only deploy)")
            version = api.version()
            nodes_after = api.nodes()
        else:
            dist = root / "dist"
            binaries: dict[str, Path] = {}
            built: list[Path] = []
            try:
                for os_name, arch in targets:
                    console.print(f"building {os_name}/{arch} worker")
                    path = dep.build_worker(root, os_name, arch, dist)
                    binaries[f"{os_name}/{arch}"] = path
                    built.append(path)
                dep.upload_binaries(cfg.control_url, cfg.token, built)
                console.print(f"uploaded {len(built)} worker binaries for `nsaas join`")
                dep.rolling_update(
                    base_url=cfg.control_url,
                    token=cfg.token,
                    nodes=nodes,
                    binaries=binaries,
                    drain_timeout=drain_timeout,
                    agent_version=dep.WORKER_VERSION,
                    log=lambda msg: console.print(f"  {msg}"),
                    reset_worker_config=reset_worker_config,
                )
                version = api.version()
                nodes_after = api.nodes()
            except dep.DeployError as exc:
                _fail(exc)
                return

    # Nodes re-register within one heartbeat after a CP restart; give them a
    # moment before calling the deploy unhealthy.
    deadline = time.time() + 30
    while True:
        offline = [n["node_id"] for n in nodes_after if n["status"] == "OFFLINE"]
        if not offline or time.time() >= deadline:
            break
        time.sleep(2)
        nodes_after = api.nodes()
    console.print(
        f"[green]deployed {dep.short(head)}[/green]: cluster reports "
        f"{version.get('deployed_commit', '')[:7]}, "
        f"{sum(1 for n in nodes_after if n['status'] == 'ONLINE')} ONLINE, "
        f"{sum(1 for n in nodes_after if n['status'] == 'PAUSED')} PAUSED"
    )
    if offline:
        _fail(ValueError(f"nodes offline after deploy: {', '.join(offline)}"))


@worker_app.command("uninstall")
def worker_uninstall_cmd(
    remove_binary: bool = typer.Option(False, "--remove-binary"),
) -> None:
    """Stop and remove the worker service (systemd --user or launchd)."""
    from cli.join import WORKER_BIN, uninstall_service

    removed = uninstall_service()
    if not removed:
        console.print("no worker service installed")
    for path in removed:
        console.print(f"removed {path}")
    if remove_binary and WORKER_BIN.exists():
        WORKER_BIN.unlink()
        console.print(f"removed {WORKER_BIN}")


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
