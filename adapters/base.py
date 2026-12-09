"""Simulator adapter contract (Python only, executed on the Control Plane).

Workers never import these modules: they only receive declarative
``BuildPlan`` / ``RunPlan`` payloads.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from control_plane.models import (
    BuildPlan,
    FingerprintSpec,
    GangResourceSpec,
    RunPlan,
    SlotContext,
    SnapshotMeta,
)


@runtime_checkable
class SimulatorAdapter(Protocol):
    name: str

    def fingerprint_rules(self) -> FingerprintSpec: ...

    def plan_resources(self, params: dict[str, Any]) -> GangResourceSpec: ...

    def make_build_plan(self, snapshot: SnapshotMeta, profile: str, jobs: int) -> BuildPlan: ...

    def materialize_slot(self, params: dict[str, Any], seed: int, slot_ctx: SlotContext) -> RunPlan: ...

    def parse_metrics(
        self, slot_result_dir: Path, exit_code: int, params: dict[str, Any] | None = None
    ) -> dict[str, Any]: ...


class AdapterError(ValueError):
    """Raised when parameters cannot be materialized into a plan."""
