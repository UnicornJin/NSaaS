"""run_hash result cache: CACHED groups, cached_from_id and --no-cache."""

from __future__ import annotations

from control_plane.db import Database
from control_plane.service import ClusterService
from control_plane.spec import MOCK_TREE_HASH, parse_spec
from tests.conftest import FakeClock, node_register

YAML = """
name: cacheable
sim_type: mock
seed: 5
matrix:
  tag: [a, b]
  sleep_sec: [1]
  fail: [false]
"""


def _submit(service: ClusterService, *, no_cache: bool = False) -> tuple[str, int, int]:
    spec = parse_spec(YAML)
    return service.submit_experiment(
        spec=spec,
        raw_yaml=YAML,
        tree_hash=MOCK_TREE_HASH,
        stream_key="pytest:main",
        build_profile="default",
        name=spec.name,
        created_by_host="pytest",
        no_cache=no_cache,
    )


def _complete(db: Database, exp_id: str, clock: FakeClock) -> None:
    for group in db.groups_for_experiment(exp_id):
        db.update_group(group["group_id"], status="SUCCEEDED", finished_at=clock())


def test_second_submission_is_served_from_cache(
    service: ClusterService, db: Database, clock: FakeClock
) -> None:
    exp1, count, cached = _submit(service)
    assert count == 2 and cached == 0
    assert {g["status"] for g in db.groups_for_experiment(exp1)} == {"PENDING"}

    # Nothing finished yet -> no cache hit.
    _exp2, _, cached2 = _submit(service)
    assert cached2 == 0

    _complete(db, exp1, clock)
    exp3, count3, cached3 = _submit(service)
    assert count3 == 2 and cached3 == 2
    rows = db.groups_for_experiment(exp3)
    assert {r["status"] for r in rows} == {"CACHED"}
    sources = {r["cached_from_id"] for r in rows}
    assert None not in sources
    assert sources <= {g["group_id"] for g in db.groups_for_experiment(exp1)}
    # Experiment with only CACHED groups is immediately COMPLETED.
    assert db.get_experiment(exp3)["status"] == "COMPLETED"


def test_no_cache_bypasses_lookup(service: ClusterService, db: Database, clock: FakeClock) -> None:
    exp1, _, _ = _submit(service)
    _complete(db, exp1, clock)

    exp2, _count, cached = _submit(service, no_cache=True)
    assert cached == 0
    assert {g["status"] for g in db.groups_for_experiment(exp2)} == {"PENDING"}


def test_cache_key_sensitive_to_params(service: ClusterService, db: Database, clock: FakeClock) -> None:
    exp1, _, _ = _submit(service)
    _complete(db, exp1, clock)

    other = YAML.replace("tag: [a, b]", "tag: [a, c]")
    spec = parse_spec(other)
    _, count, cached = service.submit_experiment(
        spec=spec,
        raw_yaml=other,
        tree_hash=MOCK_TREE_HASH,
        stream_key="pytest:main",
        build_profile="default",
        name="other",
        created_by_host="pytest",
    )
    # "a" hits the cache, "c" is new.
    assert count == 2 and cached == 1


def test_cached_group_unaffected_by_scheduler(
    service: ClusterService, db: Database, clock: FakeClock
) -> None:
    service.register(node_register())
    exp1, _, _ = _submit(service)
    _complete(db, exp1, clock)
    exp3, _, _ = _submit(service)

    service.tick()
    assert {g["status"] for g in db.groups_for_experiment(exp3)} == {"CACHED"}
    assert db.node_dict(db.get_node("node-a"))["cpu_reserved"] == 0
