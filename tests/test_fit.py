from __future__ import annotations

import dataclasses

import pytest

from drainwave import fit
from drainwave.fit import ClusterState, eviction_order, replacement_of
from drainwave.model import SnapshotError, load_snapshot
from helpers import HOSTNAME, ZONE, cluster, node, pod


@pytest.fixture
def state() -> ClusterState:
    return ClusterState.from_snapshot(load_snapshot("tests/fixtures/filter_cases.yaml"))


def incoming(**spec) -> object:
    """A pod to place; reuse the loader so the spec is parsed exactly like a real one."""
    snapshot = cluster([node("n"), pod("incoming", "n", app="web", **spec)])
    return dataclasses.replace(snapshot.pods[0], node_name=None)


def reason(state: ClusterState, p, name: str):
    return state.filter_reason(p, name)


def test_noschedule_taint_rejects_a_pod_without_toleration(state) -> None:
    assert reason(state, incoming(), "n-b1") == fit.TAINT
    assert reason(state, incoming(), "n-a2") is None


def test_equal_toleration_must_match_key_value_and_effect(state) -> None:
    tolerate = lambda **t: incoming(spec={"tolerations": [t]})  # noqa: E731
    ok = tolerate(key="dedicated", operator="Equal", value="gpu", effect="NoSchedule")
    assert reason(state, ok, "n-b1") is None
    assert reason(state, tolerate(key="dedicated", value="cpu"), "n-b1") == fit.TAINT
    assert (
        reason(state, tolerate(key="dedicated", value="gpu", effect="NoExecute"), "n-b1")
        == fit.TAINT
    )


def test_exists_without_key_tolerates_every_taint(state) -> None:
    everything = incoming(spec={"tolerations": [{"operator": "Exists"}]})
    assert reason(state, everything, "n-b1") is None
    assert reason(state, everything, "n-b2") is None


def test_exists_with_key_ignores_the_value_and_noexecute_is_checked(state) -> None:
    by_key = incoming(spec={"tolerations": [{"key": "maint", "operator": "Exists"}]})
    assert reason(state, by_key, "n-b2") is None
    assert reason(state, incoming(), "n-b2") == fit.TAINT


def test_prefer_noschedule_does_not_block() -> None:
    soft = node("soft", taints=[{"key": "k", "value": "v", "effect": "PreferNoSchedule"}])
    assert ClusterState.from_snapshot(cluster([soft])).filter_reason(incoming(), "soft") is None


def test_required_zone_anti_affinity_rejects_the_zone_with_a_replica(state) -> None:
    anti = {
        "affinity": {
            "podAntiAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": [
                    {"labelSelector": {"matchLabels": {"app": "web"}}, "topologyKey": ZONE}
                ]
            }
        }
    }
    p = incoming(spec={**anti, "tolerations": [{"operator": "Exists"}]})
    assert reason(state, p, "n-a2") == fit.ANTI_AFFINITY  # same zone as web-0 on n-a1
    assert reason(state, p, "n-b1") is None
    assert reason(state, p, "n-b2") is None


def test_hostname_anti_affinity_only_rejects_the_same_node(state) -> None:
    anti = {
        "affinity": {
            "podAntiAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": [
                    {"labelSelector": {"matchLabels": {"app": "web"}}, "topologyKey": HOSTNAME}
                ]
            }
        }
    }
    p = incoming(spec=anti)
    assert reason(state, p, "n-a1") == fit.ANTI_AFFINITY
    assert reason(state, p, "n-a2") is None


def test_running_pod_with_anti_affinity_refuses_a_matching_newcomer() -> None:
    guard = pod(
        "guard",
        "n1",
        app="etcd",
        spec={
            "affinity": {
                "podAntiAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": [
                        {"labelSelector": {"matchLabels": {"app": "etcd"}}, "topologyKey": HOSTNAME}
                    ]
                }
            }
        },
    )
    state = ClusterState.from_snapshot(cluster([node("n1"), node("n2"), guard]))
    newcomer = dataclasses.replace(
        cluster([node("x"), pod("etcd-9", "x", app="etcd")]).pods[0], node_name=None
    )
    assert state.filter_reason(newcomer, "n1") == fit.ANTI_AFFINITY
    assert state.filter_reason(newcomer, "n2") is None


def test_node_selector_and_required_node_affinity(state) -> None:
    tol = {"tolerations": [{"operator": "Exists"}]}
    assert reason(state, incoming(spec={"nodeSelector": {"disk": "ssd"}, **tol}), "n-b2") is None
    assert (
        reason(state, incoming(spec={"nodeSelector": {"disk": "ssd"}, **tol}), "n-a2")
        == fit.NODE_SELECTOR
    )

    def affinity(*expressions):
        return {
            "affinity": {
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [{"matchExpressions": list(expressions)}]
                    }
                }
            },
            **tol,
        }

    rack = {"key": "rack", "operator": "Gt", "values": ["10"]}
    assert reason(state, incoming(spec=affinity(rack)), "n-b2") is None
    assert reason(state, incoming(spec=affinity(rack)), "n-a2") == fit.NODE_AFFINITY
    zone = {"key": ZONE, "operator": "NotIn", "values": ["zone-a"]}
    assert reason(state, incoming(spec=affinity(zone)), "n-a2") == fit.NODE_AFFINITY


def test_cpu_memory_and_pod_count_limits() -> None:
    items = [
        node("small", cpu="1", memory="2Gi", pods=1),
        pod("a", "small", cpu="600m", memory="1Gi"),
    ]
    state = ClusterState.from_snapshot(cluster(items))
    assert state.filter_reason(incoming(cpu="500m"), "small") == fit.CPU
    assert state.filter_reason(incoming(cpu="100m", memory="2Gi"), "small") == fit.MEMORY
    assert state.filter_reason(incoming(cpu="100m", memory="100Mi"), "small") == fit.PODS


def test_cordoned_and_unschedulable_nodes_take_nothing() -> None:
    state = ClusterState.from_snapshot(cluster([node("a"), node("b", unschedulable=True)]))
    assert state.filter_reason(incoming(), "b") == fit.CORDONED
    state.cordoned.add("a")
    assert state.filter_reason(incoming(), "a") == fit.CORDONED
    assert state.place(incoming()) is None


def test_place_prefers_the_emptier_node_and_breaks_ties_by_name() -> None:
    items = [node("b"), node("a"), node("c"), pod("busy", "a", cpu="2"), pod("busy2", "b", cpu="2")]
    state = ClusterState.from_snapshot(cluster(items))
    assert state.place(incoming()) == "c"
    state.add(dataclasses.replace(incoming(cpu="2"), name="x"), "c")
    assert state.place(incoming()) == "a"  # all equal now: lowest name wins


def test_daemonset_pods_do_not_use_capacity() -> None:
    ds = pod("ds", "n1", cpu="3900m", owner=("DaemonSet", "agent"))
    state = ClusterState.from_snapshot(cluster([node("n1"), ds]))
    assert state.used_cpu("n1") == 0
    assert state.place(incoming(cpu="3")) == "n1"


def test_reasons_count_rejections_per_cause(state) -> None:
    assert state.reasons(incoming(), exclude=["n-a1"]) == {fit.TAINT: 2}


def test_eviction_order_is_largest_first_then_name() -> None:
    snapshot = cluster(
        [node("n"), pod("b", "n", cpu="1"), pod("a", "n", cpu="1"), pod("big", "n", cpu="2")]
    )
    assert [p.name for p in eviction_order(snapshot.pods)] == ["big", "a", "b"]


def test_replacement_keeps_the_spec_but_is_unscheduled_and_unready() -> None:
    original = cluster([node("n"), pod("x", "n", app="w", cpu="250m")]).pods[0]
    fresh = replacement_of(original)
    assert (fresh.node_name, fresh.ready, fresh.generation) == (None, False, 1)
    assert (fresh.key, fresh.cpu, fresh.labels) == (original.key, 250, original.labels)


def test_copy_is_independent() -> None:
    state = ClusterState.from_snapshot(cluster([node("n"), pod("x", "n")]))
    clone = state.copy()
    clone.remove(clone.pods_on("n")[0])
    assert len(state.pods_on("n")) == 1 and state.used_cpu("n") == 500
    assert clone.used_cpu("n") == 0


def _node_terms(*terms):
    return {
        "tolerations": [{"operator": "Exists"}],
        "affinity": {
            "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": list(terms)}
            }
        },
    }


def test_match_fields_node_name_pins_the_pod_to_that_node(state) -> None:
    pinned = _node_terms(
        {"matchFields": [{"key": "metadata.name", "operator": "In", "values": ["n-b2"]}]}
    )
    assert reason(state, incoming(spec=pinned), "n-b2") is None
    assert reason(state, incoming(spec=pinned), "n-a2") == fit.NODE_AFFINITY
    avoid = _node_terms(
        {"matchFields": [{"key": "metadata.name", "operator": "NotIn", "values": ["n-b2"]}]}
    )
    assert reason(state, incoming(spec=avoid), "n-b2") == fit.NODE_AFFINITY
    assert reason(state, incoming(spec=avoid), "n-a2") is None


def test_match_fields_and_expressions_in_one_term_must_both_hold(state) -> None:
    both = _node_terms(
        {
            "matchExpressions": [{"key": "disk", "operator": "In", "values": ["ssd"]}],
            "matchFields": [{"key": "metadata.name", "operator": "In", "values": ["n-a2"]}],
        }
    )
    assert reason(state, incoming(spec=both), "n-a2") == fit.NODE_AFFINITY  # no ssd label
    assert reason(state, incoming(spec=both), "n-b2") == fit.NODE_AFFINITY  # wrong name


def test_empty_node_selector_term_matches_no_node(state) -> None:
    assert reason(state, incoming(spec=_node_terms({})), "n-a2") == fit.NODE_AFFINITY


def test_unsupported_match_fields_are_rejected() -> None:
    bad = _node_terms(
        {"matchFields": [{"key": "spec.unschedulable", "operator": "In", "values": ["x"]}]}
    )
    with pytest.raises(SnapshotError, match="matchFields key"):
        incoming(spec=bad)
    op = _node_terms({"matchFields": [{"key": "metadata.name", "operator": "Exists"}]})
    with pytest.raises(SnapshotError, match="operator"):
        incoming(spec=op)


def _anti(term):
    return {
        "tolerations": [{"operator": "Exists"}],
        "affinity": {"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [term]}},
    }


def test_anti_affinity_term_without_label_selector_matches_no_pod(state) -> None:
    p = incoming(spec=_anti({"topologyKey": ZONE}))
    assert reason(state, p, "n-a2") is None  # web-0 shares the zone but nothing is selected


def test_anti_affinity_empty_label_selector_matches_every_pod(state) -> None:
    p = incoming(spec=_anti({"labelSelector": {}, "topologyKey": ZONE}))
    assert reason(state, p, "n-a2") == fit.ANTI_AFFINITY


def test_anti_affinity_namespace_selector_is_rejected() -> None:
    term = {"labelSelector": {}, "namespaceSelector": {}, "topologyKey": ZONE}
    with pytest.raises(SnapshotError, match="namespaceSelector"):
        incoming(spec=_anti(term))
