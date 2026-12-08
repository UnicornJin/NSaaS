"""Experiment specs: matrix expansion, run hashing, adapter validation."""

from __future__ import annotations

import pytest
from control_plane.spec import (
    SpecError,
    compute_run_hash,
    expand_params,
    parse_spec,
    validate_params,
)

YAML = """
name: matrix-demo
sim_type: mock
seed: 11
defaults:
  cores: 2
matrix:
  tag: [a, b]
  sleep_sec: [1, 2, 3]
  fail: [false, true]
"""


def test_matrix_is_cartesian_product() -> None:
    spec = parse_spec(YAML)
    combos = expand_params(spec)
    assert len(combos) == 12
    assert combos[0] == {"cores": 2, "tag": "a", "sleep_sec": 1, "fail": False}
    assert {c["tag"] for c in combos} == {"a", "b"}
    assert {c["sleep_sec"] for c in combos} == {1, 2, 3}


def test_run_hash_is_stable_and_param_sensitive() -> None:
    a = compute_run_hash("mock", "0" * 64, "default", {"tag": "x", "sleep_sec": 1}, 0)
    b = compute_run_hash("mock", "0" * 64, "default", {"sleep_sec": 1, "tag": "x"}, 0)
    c = compute_run_hash("mock", "0" * 64, "default", {"tag": "x", "sleep_sec": 2}, 0)
    assert a == b
    assert a != c


def test_unknown_simulator_rejected() -> None:
    with pytest.raises(SpecError):
        parse_spec("name: x\nsim_type: ns4\nmatrix:\n  tag: [a]\n")


def test_invalid_matrix_shape_rejected() -> None:
    with pytest.raises(SpecError):
        parse_spec("name: x\nsim_type: mock\nmatrix: [1,2]\n")


def test_validate_params_accepts_mock_and_rejects_bad_sleep() -> None:
    validate_params("mock", {"tag": "ok", "sleep_sec": 1, "fail": False, "mem_mb": 0})
    with pytest.raises(ValueError):
        validate_params("mock", {"tag": "bad", "sleep_sec": 10**9})
