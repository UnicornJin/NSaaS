"""Experiment spec parsing and parameter-matrix expansion.

Shared by the CLI (to preview the matrix) and the Control Plane (authoritative
expansion). ``exp.yaml`` shape::

    name: mock-smoke
    sim_type: mock
    stream_key: dev-seat:main
    build_profile: default
    seed: 7
    defaults:            # applied to every combination
      cores: 1
      mem_mb: 0
    matrix:
      tag: [a, b, c]
      sleep_sec: [1, 2, 3]
      fail: [false, false, true]
"""

from __future__ import annotations

import hashlib
import itertools
import json
from dataclasses import dataclass, field
from typing import Any

import yaml
from adapters.registry import get_adapter, known_simulators

MOCK_TREE_HASH = "0" * 64


class SpecError(ValueError):
    """Raised when ``exp.yaml`` is malformed."""


@dataclass(slots=True)
class ExperimentSpec:
    name: str
    sim_type: str
    stream_key: str
    build_profile: str
    seed: int
    defaults: dict[str, Any] = field(default_factory=dict)
    matrix: dict[str, list[Any]] = field(default_factory=dict)
    tasks: list[dict[str, Any]] = field(default_factory=list)
    repo: str | None = None
    repo_id: str | None = None
    fingerprint_exclude: list[str] = field(default_factory=list)
    tree_hash: str = MOCK_TREE_HASH
    raw_yaml: str = ""

    def expand(self) -> list[dict[str, Any]]:
        if self.tasks:
            return [{**self.defaults, **task} for task in self.tasks]
        if not self.matrix:
            return [dict(self.defaults)]
        keys = list(self.matrix)
        value_lists: list[list[Any]] = []
        for key in keys:
            values = self.matrix[key]
            if not isinstance(values, list) or not values:
                raise SpecError(f"matrix.{key} must be a non-empty list")
            value_lists.append(values)
        combos: list[dict[str, Any]] = []
        for combo in itertools.product(*value_lists):
            params = dict(self.defaults)
            params.update(dict(zip(keys, combo, strict=True)))
            combos.append(params)
        return combos


def parse_spec(text: str) -> ExperimentSpec:
    try:
        doc = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise SpecError(f"invalid YAML: {exc}") from exc
    if not isinstance(doc, dict):
        raise SpecError("exp.yaml must be a YAML mapping")

    sim_type = str(doc.get("sim_type", "mock"))
    if sim_type not in known_simulators():
        raise SpecError(f"unsupported sim_type {sim_type!r} (known: {', '.join(known_simulators())})")

    matrix = doc.get("matrix") or {}
    if not isinstance(matrix, dict):
        raise SpecError("matrix must be a mapping of parameter name -> list")
    defaults = doc.get("defaults") or {}
    if not isinstance(defaults, dict):
        raise SpecError("defaults must be a mapping")

    # Declarative, project-owned build/run/metrics hooks. They are merged into
    # every task's params so adapters (and the worker) can honour them without
    # touching NSaaS code.
    defaults = dict(defaults)
    build_block = doc.get("build") or {}
    run_block = doc.get("run") or {}
    metrics_block = doc.get("metrics_extract") or {}
    if build_block:
        if not isinstance(build_block, dict):
            raise SpecError("build must be a mapping")
        for key in (
            "subdir",
            "configure_cmd",
            "build_cmd",
            "pre_build_cmd",
            "configure_if",
            "preserve_paths",
            "build_cores",
            "build_mem_mb",
        ):
            if key in build_block:
                defaults[key] = build_block[key]
    if run_block:
        if not isinstance(run_block, dict):
            raise SpecError("run must be a mapping")
        for key in (
            "cmd",
            "cwd",
            "env",
            "timeout_sec",
            "setup_cmd",
            "teardown_cmd",
            "setup_timeout_sec",
            "teardown_timeout_sec",
        ):
            if key in run_block:
                defaults["run_cmd" if key == "cmd" else f"run_{key}"] = run_block[key]
    if metrics_block:
        if not isinstance(metrics_block, dict):
            raise SpecError("metrics_extract must be a mapping")
        defaults["metrics_extract"] = metrics_block

    fingerprint_block = doc.get("fingerprint") or {}
    if fingerprint_block and not isinstance(fingerprint_block, dict):
        raise SpecError("fingerprint must be a mapping")
    fingerprint_exclude = [str(p) for p in (fingerprint_block.get("exclude") or [])]
    if fingerprint_exclude:
        defaults["fingerprint_exclude"] = fingerprint_exclude
    tasks = doc.get("tasks") or []
    if not isinstance(tasks, list) or any(not isinstance(t, dict) for t in tasks):
        raise SpecError("tasks must be a list of parameter mappings")
    if tasks and matrix:
        raise SpecError("use either `tasks` or `matrix`, not both")

    return ExperimentSpec(
        name=str(doc.get("name") or "unnamed-experiment"),
        sim_type=sim_type,
        stream_key=str(doc.get("stream_key") or "local:main"),
        build_profile=str(doc.get("build_profile") or "default"),
        seed=int(doc.get("seed", 0) or 0),
        defaults=defaults,
        matrix=matrix,
        tasks=tasks,
        repo=str(doc["repo"]) if doc.get("repo") else None,
        repo_id=str(doc["repo_id"]) if doc.get("repo_id") else None,
        fingerprint_exclude=fingerprint_exclude,
        tree_hash=str(doc.get("tree_hash") or MOCK_TREE_HASH),
        raw_yaml=text,
    )


def expand_params(spec: ExperimentSpec) -> list[dict[str, Any]]:
    """Expand the spec's parameter matrix (cartesian product)."""
    return spec.expand()


def canonical_params(params: dict[str, Any]) -> str:    return json.dumps(params, sort_keys=True, separators=(",", ":"), default=str)


def compute_run_hash(
    sim_type: str, tree_hash: str, build_profile: str, params: dict[str, Any], seed: int
) -> str:
    material = f"{sim_type}|{tree_hash}|{build_profile}|{canonical_params(params)}|{seed}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def validate_params(sim_type: str, params: dict[str, Any]) -> None:
    """Delegate parameter validation to the adapter by planning + materializing."""
    from control_plane.models import SlotContext

    adapter = get_adapter(sim_type)
    spec = adapter.plan_resources(params)
    adapter.materialize_slot(
        params,
        seed=0,
        slot_ctx=SlotContext(
            slot_id="slot_probe",
            rank=0,
            gang_size=spec.gang_size,
            node_id="probe",
            fabric_ip="127.0.0.1",
        ),
    )
