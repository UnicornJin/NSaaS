"""Adapter registry.

``mock``      — Milestone 1 execution-only workload
``cmake``     — generic CMake C++ projects (M2 fixtures, custom simulators)
``ns3``       — ns-3 checkouts (``./ns3 configure`` + ``./ns3 build``)
``htsim``     — Makefile-based htsim sub-binaries with ``.topo`` / ``.cm`` files
``days``      — Rust/Cargo distributed simulator (``builder_distribute``)
"""

from __future__ import annotations

from adapters.base import SimulatorAdapter
from adapters.cmake import CMakeAdapter
from adapters.days import DaysAdapter
from adapters.htsim import HTSimAdapter
from adapters.mock import MockAdapter
from adapters.ns3 import NS3Adapter

_ADAPTERS: dict[str, SimulatorAdapter] = {
    adapter.name: adapter
    for adapter in (MockAdapter(), CMakeAdapter(), NS3Adapter(), HTSimAdapter(), DaysAdapter())
}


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
