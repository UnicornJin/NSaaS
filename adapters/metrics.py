"""Shared output-metric extraction used by the non-``mock`` adapters.

Adapters declare which files to look at; this module turns whatever the
simulator wrote into a flat ``dict`` stored in ``task_groups.metrics_json``:

1. a JSON object (``metrics.json`` / ``results.json`` / adapter override),
2. a CSV table (header row + first data row),
3. ``key=value`` lines on stdout (``key: value`` also accepted).
"""

from __future__ import annotations

import csv
import json
import re
from pathlib import Path
from typing import Any

_KV = re.compile(r"^\s*([A-Za-z_][\w./-]*)\s*[=:]\s*([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)\s*$")


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _read_csv(path: Path) -> dict[str, Any] | None:
    try:
        with path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            row = next(reader, None)
    except OSError:
        return None
    if not row:
        return None
    out: dict[str, Any] = {}
    for key, value in row.items():
        if key is None:
            continue
        out[key] = _coerce(value)
    return out


def _coerce(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    text = value.strip()
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        return text


def apply_extract(
    result_dir: Path, metrics: dict[str, Any], rules: dict[str, Any] | None
) -> dict[str, Any]:
    """Apply ``exp.yaml -> metrics_extract`` rules on top of the base metrics."""
    if not isinstance(rules, dict):
        return metrics
    result_dir = Path(result_dir)

    for pattern in rules.get("files") or []:
        for path in sorted(result_dir.glob(str(pattern))):
            if not path.is_file():
                continue
            if path.suffix == ".json":
                data = _read_json(path)
            elif path.suffix in {".csv", ".tsv"}:
                data = _read_csv(path)
            else:
                continue
            if data:
                metrics.update(data)

    stdout_rules = rules.get("stdout") or {}
    if isinstance(stdout_rules, dict) and stdout_rules:
        stdout = result_dir / str(rules.get("stdout_file", "stdout.log"))
        text = stdout.read_text(encoding="utf-8", errors="replace") if stdout.is_file() else ""
        for key, pattern in stdout_rules.items():
            try:
                match = re.search(str(pattern), text, re.MULTILINE)
            except re.error:
                continue
            if match:
                value = match.group(1) if match.groups() else match.group(0)
                metrics[str(key)] = _coerce(value)
    return metrics


def parse_outputs(
    result_dir: Path,
    exit_code: int,
    *,
    json_files: tuple[str, ...] = ("metrics.json", "results.json"),
    csv_files: tuple[str, ...] = ("metrics.csv", "results.csv"),
    stdout_name: str = "stdout.log",
) -> dict[str, Any]:
    result_dir = Path(result_dir)
    metrics: dict[str, Any] = {"exit_code": exit_code, "ok": exit_code == 0}

    for name in json_files:
        path = result_dir / name
        if path.is_file():
            data = _read_json(path)
            if data is not None:
                metrics.update(data)
                metrics["metrics_source"] = name
                break

    if "metrics_source" not in metrics:
        for name in csv_files:
            path = result_dir / name
            if path.is_file():
                data = _read_csv(path)
                if data is not None:
                    metrics.update(data)
                    metrics["metrics_source"] = name
                    break

    if "metrics_source" not in metrics:
        stdout = result_dir / stdout_name
        if stdout.is_file():
            parsed: dict[str, Any] = {}
            try:
                lines = stdout.read_text(encoding="utf-8", errors="replace").splitlines()
            except OSError:
                lines = []
            for line in lines[-500:]:
                match = _KV.match(line)
                if match:
                    parsed[match.group(1)] = _coerce(match.group(2))
            if parsed:
                metrics.update(parsed)
                metrics["metrics_source"] = "stdout"

    metrics["ok"] = exit_code == 0
    return metrics
