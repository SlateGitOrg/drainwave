from __future__ import annotations

import dataclasses

import pytest
from hypothesis import given
from hypothesis import strategies as st

from drainwave import pdb as pdb_math
from drainwave.fit import ClusterState
from drainwave.model import load_snapshot
from drainwave.pdb import evaluate, evaluate_all, scaled_value, selects
from helpers import cluster, node, pdb, pod, web


@pytest.fixture(scope="module")
def math_snapshot():
    return load_snapshot("tests/fixtures/pdb_math.yaml")


def status(snapshot, name):
    budget = next(p for p in snapshot.pdbs if p.name == name)
    return evaluate(snapshot, budget, snapshot.pods)


def test_min_available_percent_rounds_up(math_snapshot) -> None:
    result = status(math_snapshot, "web-min-half")
    assert (result.expected, result.desired_healthy) == (7, 4)  # ceil(3.5)
    assert (result.current_healthy, result.disruptions_allowed) == (7, 3)


def test_max_unavailable_percent_rounds_up_so_fewer_must_stay(math_snapshot) -> None:
    result = status(math_snapshot, "web-max-half")
    assert (result.expected, result.desired_healthy) == (7, 3)  # 7 - ceil(3.5)
    assert result.disruptions_allowed == 4


def test_max_unavailable_one_with_all_or_one_missing(math_snapshot) -> None:
    healthy = status(math_snapshot, "db-max-one")
    assert healthy.current_healthy == 4  # db-4 is unready in the fixture
    assert (healthy.desired_healthy, healthy.disruptions_allowed) == (4, 0)

    fixed = [
        dataclasses.replace(p, ready=True) if p.name == "db-4" else p for p in math_snapshot.pods
    ]
    budget = next(p for p in math_snapshot.pdbs if p.name == "db-max-one")
    all_ready = evaluate(math_snapshot, budget, fixed)
    assert (all_ready.current_healthy, all_ready.disruptions_allowed) == (5, 1)


def test_integer_min_available_uses_matched_pod_count(math_snapshot) -> None:
    result = status(math_snapshot, "batch-min-three")
    assert (result.matched, result.expected, result.desired_healthy) == (4, 4, 3)
    assert result.disruptions_allowed == 1


def test_expected_count_comes_from_the_controller_not_the_pods() -> None:
    items = [
        node("n1"),
        *web("api", ["n1"] * 5, replicas=7),
        pdb("api", "api", min_available="50%"),
    ]
    snapshot = cluster(items)
    result = evaluate(snapshot, snapshot.pdbs[0], snapshot.pods)
    assert (result.matched, result.expected) == (5, 7)
    assert (result.desired_healthy, result.disruptions_allowed) == (4, 1)


def test_expression_selector_in_fixture(math_snapshot) -> None:
    result = status(math_snapshot, "web-expressions")
    assert result.matched == 12  # 7 web pods and 5 db pods, no batch pods


def test_budget_selects_only_its_own_namespace_and_needs_a_selector() -> None:
    snapshot = cluster(
        [node("n1"), *web("api", ["n1"], ns="shop"), pdb("p", "api", ns="app", min_available=1)]
    )
    assert not selects(snapshot.pdbs[0], snapshot.pods[0])
    empty = pdb("p", "api", ns="shop", min_available=1)
    empty["spec"].pop("selector")
    assert not selects(
        cluster([node("n1"), *web("api", ["n1"], ns="shop"), empty]).pdbs[0], snapshot.pods[0]
    )


def test_unready_pods_do_not_count_as_healthy() -> None:
    items = [node("n1"), *web("api", ["n1"] * 3), pdb("api", "api", max_unavailable=1)]
    items[-2]["status"]["conditions"] = [{"type": "Ready", "status": "False"}]
    snapshot = cluster(items)
    result = evaluate(snapshot, snapshot.pdbs[0], snapshot.pods)
    assert (result.current_healthy, result.disruptions_allowed, result.headroom) == (2, 0, 0)


def test_same_name_deployment_and_statefulset_are_counted_separately() -> None:
    sts = {
        "kind": "StatefulSet",
        "metadata": {"name": "x", "namespace": "app"},
        "spec": {"replicas": 3},
    }
    items = [node("n1"), *web("x", ["n1", "n1"]), sts]
    items += [pod(f"x-sts-{i}", "n1", app="x", owner=("StatefulSet", "x")) for i in range(3)]
    items.append(pdb("x", "x", max_unavailable=1))
    snapshot = cluster(items)
    result = evaluate(snapshot, snapshot.pdbs[0], snapshot.pods)
    assert (result.matched, result.expected, result.desired_healthy) == (5, 5, 4)


def test_evaluate_all_keys_by_namespace_and_name(math_snapshot) -> None:
    statuses = evaluate_all(math_snapshot, ClusterState.from_snapshot(math_snapshot).all_pods())
    assert set(statuses) == {f"shop/{p.name}" for p in math_snapshot.pdbs}


def test_pdb_index_lists_every_budget_selecting_a_pod(math_snapshot) -> None:
    index = pdb_math.pdb_index(math_snapshot)
    assert index["shop/web-5d-0"] == (
        "shop/web-expressions",
        "shop/web-max-half",
        "shop/web-min-half",
    )


@given(st.integers(0, 100), st.integers(0, 500))
def test_scaled_value_rounds_up_and_down(percent: int, total: int) -> None:
    up = scaled_value(f"{percent}%", total)
    down = scaled_value(f"{percent}%", total, round_up=False)
    assert up - down in (0, 1)
    assert down <= percent * total / 100 <= up


@given(st.integers(1, 30), st.integers(0, 30), st.integers(0, 30))
def test_allowed_is_never_negative_or_above_healthy(
    replicas: int, unready: int, budget: int
) -> None:
    unready = min(unready, replicas)
    items = [node("n1"), *web("api", ["n1"] * replicas), pdb("api", "api", max_unavailable=budget)]
    for item in items[3 : 3 + unready]:
        item["status"]["conditions"] = [{"type": "Ready", "status": "False"}]
    snapshot = cluster(items)
    result = evaluate(snapshot, snapshot.pdbs[0], snapshot.pods)
    assert 0 <= result.disruptions_allowed <= result.current_healthy
