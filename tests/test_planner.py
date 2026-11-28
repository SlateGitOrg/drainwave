from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from drainwave import synth
from drainwave.bench import run_one
from drainwave.model import snapshot_from_object
from drainwave.planner import (
    Plan,
    PlanBlockedError,
    Planner,
    PlanStuckError,
    initial_state,
    plan_from_dict,
)
from drainwave.simulate import simulate
from helpers import cluster, node, pdb, spread, web

ZONE_B_TRIO = {"worker-b1", "worker-b2", "worker-b3"}


@pytest.fixture(scope="module")
def seed7_plan(seed7):
    return Planner(seed7, allow_blocked="skip").plan()


def etcd_nodes(snapshot) -> set[str]:
    return {p.node_name for p in snapshot.pods if p.labels.get("app") == "etcd-events"}


def test_seed7_plan_never_pairs_etcd_nodes_or_the_zone_b_trio(seed7, seed7_plan) -> None:
    etcd = etcd_nodes(seed7)
    assert len(etcd) == 5
    for wave in seed7_plan.waves:
        assert len(set(wave.nodes) & etcd) <= 1
        assert not ZONE_B_TRIO <= set(wave.nodes)
        assert len(wave.nodes) <= 3


def test_seed7_plan_drains_every_unblocked_node_exactly_once(seed7, seed7_plan) -> None:
    drained = [n for w in seed7_plan.waves for n in w.nodes]
    skipped = {s.node for s in seed7_plan.skipped}
    assert len(drained) == len(set(drained))
    assert set(drained) | skipped == set(seed7.nodes)
    assert skipped == {"worker-a1", "worker-a2", "worker-c1", "worker-c2"}


def test_blocked_cluster_is_refused_without_skip(seed7) -> None:
    with pytest.raises(PlanBlockedError) as error:
        Planner(seed7).plan()
    assert "5 blockers" in str(error.value)


@pytest.mark.parametrize("seed", [7, *range(100, 150)])
def test_every_plan_replays_without_a_429(seed) -> None:
    snapshot = snapshot_from_object(synth.generate(seed))
    plan = Planner(snapshot, allow_blocked="skip").plan()
    result = simulate(snapshot, plan)
    assert result.throttled == 0
    assert result.violations == []
    assert result.waves_completed == len(plan.waves)
    assert result.clean


def test_naive_zone_b_wave_is_throttled_by_the_etcd_budget(seed7) -> None:
    result = simulate(seed7, Plan.manual([sorted(ZONE_B_TRIO)]))
    assert result.throttled > 0
    assert "platform/etcd-events" in result.throttled_pdbs
    assert result.stalled
    assert result.stalled_wave == 1
    assert not result.clean


def test_plan_json_is_byte_identical_across_processes(seed7_file) -> None:
    """Two fresh interpreters with different string-hash seeds must print the same plan."""

    def run(hash_seed: str) -> str:
        env = {**os.environ, "PYTHONHASHSEED": hash_seed}
        done = subprocess.run(
            [sys.executable, "-m", "drainwave", "plan", str(seed7_file)]
            + ["--allow-blocked", "skip", "--format", "json"],
            capture_output=True,
            text=True,
            env=env,
            check=True,
        )
        return done.stdout

    first = run("1")
    assert first == run("2")
    assert json.loads(first)["waves"]


def test_plan_json_reload_keeps_the_waves_a_replay_needs(seed7_plan) -> None:
    reloaded = plan_from_dict(seed7_plan.to_dict())
    assert [w.nodes for w in reloaded.waves] == [w.nodes for w in seed7_plan.waves]
    assert reloaded.skipped == seed7_plan.skipped
    assert reloaded.max_parallel == seed7_plan.max_parallel


def test_greedy_algorithm_makes_no_optimality_claim(seed7) -> None:
    plan = Planner(seed7, allow_blocked="skip", algorithm="greedy").plan()
    assert plan.algorithm == "greedy"
    assert plan.proved_optimal is None


def test_one_disruption_budget_allows_one_pod_per_wave() -> None:
    items = [
        *(node(f"n{i}") for i in range(1, 5)),
        *web("api", ["n1", "n2", "n3"], spec=spread("api")),
        pdb("api", "api", max_unavailable=1),
    ]
    plan = Planner(cluster(items), max_parallel=3).plan()
    assert all(w.evictions <= 1 for w in plan.waves)
    assert sum(w.evictions for w in plan.waves) >= 3
    busy = [w for w in plan.waves if w.evictions]
    assert all(w.tightest_pdb == "app/api" and w.remaining_budget == 0 for w in busy)
    assert plan.proved_optimal is True


def test_unconstrained_nodes_share_waves_up_to_max_parallel() -> None:
    items = [node(f"n{i}") for i in range(1, 7)]
    plan = Planner(cluster(items), max_parallel=2).plan()
    assert [len(w.nodes) for w in plan.waves] == [2, 2, 2]


def test_replacement_must_fit_outside_the_wave() -> None:
    items = [node("n1", cpu="1"), node("n2", cpu="1"), *web("api", ["n1", "n2"], cpu="400m")]
    items.append(pdb("api", "api", max_unavailable=2))
    plan = Planner(cluster(items), max_parallel=2).plan()
    assert [w.nodes for w in plan.waves] == [("n1",), ("n2",)]


def stuck_cluster():
    """Draining n1 piles its pod onto n2, which a one-disruption budget then cannot drain."""
    items = [node(f"n{i}") for i in (1, 2, 3)]
    return cluster([*items, *web("api", ["n1", "n2", "n3"]), pdb("api", "api", max_unavailable=1)])


def test_stuck_node_is_an_error_unless_skipped() -> None:
    with pytest.raises(PlanStuckError) as error:
        Planner(stuck_cluster()).plan()
    assert error.value.nodes == ["n2"]
    plan = Planner(stuck_cluster(), allow_blocked="skip").plan()
    assert [(s.node, s.reasons) for s in plan.skipped] == [("n2", ("STUCK",))]
    assert plan.algorithm == "exact"
    assert sorted(n for w in plan.waves for n in w.nodes) == ["n1", "n3"]


def test_replace_mode_adds_surge_nodes_to_the_pool() -> None:
    items = [node("n1", cpu="1"), node("n2", cpu="1"), *web("api", ["n1", "n2"], cpu="400m")]
    items.append(pdb("api", "api", max_unavailable=1))
    snapshot = cluster(items)
    plan = Planner(snapshot, mode="replace", surge_nodes=1).plan()
    assert plan.mode == "replace"
    assert len(plan.surge_nodes) == 1
    assert plan.waves[0].moves[0].target == plan.surge_nodes[0]
    assert set(initial_state(snapshot, 1).nodes) - set(initial_state(snapshot, 0).nodes) == set(
        plan.surge_nodes
    )


def test_surge_nodes_need_replace_mode(seed7) -> None:
    with pytest.raises(ValueError, match="replace"):
        Planner(seed7, surge_nodes=1)


def test_branch_and_bound_matches_brute_force_on_small_clusters() -> None:
    rows = [row for row in (run_one(seed, 3) for seed in range(1, 13)) if row is not None]
    assert len(rows) >= 5
    for row in rows:
        assert row.exact == row.brute
        assert row.greedy >= row.brute
        assert row.clean
