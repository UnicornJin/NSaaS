"""Adapter registry. Milestone 1 ships ``mock`` only."""

from __future__ import annotations

from adapters.base import SimulatorAdapter
from adapters.mock import MockAdapter

_ADAPTERS: dict[str, SimulatorAdapter] = {MockAdapter().name: MockAdapter()}


class UnknownSimulator(KeyError):
    pass


def get_adapter(sim_type: str) -> SimulatorAdapter:
    try:
        return _ADAPTERS[sim_type]
    except KeyError as exc:
        known = ", ".join(sorted(_ADAPTERS))
        raise UnknownSimulator(f"unknown simulator {sim_type!r} (known: {known})") from exc


def known_simulators() -> list[str]:
    return sorted(_ADAPTERS)
