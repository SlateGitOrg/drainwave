from __future__ import annotations

import json

import pytest

from drainwave import synth
from drainwave.model import (
    LabelSelector,
    Requirement,
    SnapshotError,
    load_snapshot,
    parse_snapshot,
    snapshot_from_object,
)
from helpers import cluster, deployment, node, pdb, pod


def test_json_and_yaml_load_the_same_snapshot() -> None:
    document = synth.generate(3)
    from_json = parse_snapshot(synth.dumps(document, "json"))
    from_yaml = parse_snapshot(synth.dumps(document, "yaml"))
    assert from_json.nodes == from_yaml.nodes
    assert from_json.pods == from_yaml.pods
    assert from_json.pdbs == from_yaml.pdbs


def test_pod_resolves_through_replicaset_to_deployment() -> None:
    snapshot = cluster(
        [
            node("n1"),
            *deployment("api", 3),
            pod("api-0", "n1", app="api", owner=("ReplicaSet", "api-rs")),
        ]
    )
    workload = snapshot.workload_of(snapshot.pods[0])
    assert (workload.kind, workload.name, workload.key) == ("Deployment", "api", "app/api")
    assert snapshot.replicas_of(workload) == 3


def test_replicaset_without_deployment_stays_the_workload() -> None:
    snapshot = cluster([node("n1"), pod("x", "n1", owner=("ReplicaSet", "orphan-rs"))])
    assert snapshot.workload_of(snapshot.pods[0]).kind == "ReplicaSet"
    assert snapshot.workload_of(snapshot.pods[0]).name == "orphan-rs"


def test_bare_pod_has_no_workload() -> None:
    snapshot = cluster([node("n1"), pod("debug", "n1")])
    assert snapshot.workload_of(snapshot.pods[0]) is None


def test_pdb_math_fixture_loads_every_kind() -> None:
    snapshot = load_snapshot("tests/fixtures/pdb_math.yaml")
    assert len(snapshot.pods) == 16
    assert {p.key for p in snapshot.pdbs} >= {"shop/web-min-half", "shop/db-max-one"}
    assert snapshot.controllers[("Deployment", "shop", "web")].replicas == 7


def test_terminal_and_unscheduled_pods_are_dropped() -> None:
    items = [node("n1"), pod("done", "n1", phase="Succeeded"), pod("run", "n1")]
    pending = pod("waiting", "n1")
    del pending["spec"]["nodeName"]
    assert [p.name for p in cluster([*items, pending]).pods] == ["run"]


def test_pod_on_unknown_node_is_an_error() -> None:
    with pytest.raises(SnapshotError, match="unknown node"):
        cluster([node("n1"), pod("lost", "ghost")])


def test_snapshot_needs_nodes() -> None:
    with pytest.raises(SnapshotError, match="no Node"):
        snapshot_from_object({"kind": "List", "items": []})


def test_pdb_needs_exactly_one_budget_field() -> None:
    both = pdb("p", "x", min_available=1, max_unavailable=1)
    with pytest.raises(SnapshotError, match="exactly one"):
        cluster([node("n1"), both])


def test_daemonset_and_mirror_pods_are_ignored_by_drain() -> None:
    mirror = pod("static", "n1")
    mirror["metadata"]["annotations"] = {"kubernetes.io/config.mirror": "abc"}
    snapshot = cluster(
        [node("n1"), pod("ds", "n1", owner=("DaemonSet", "agent")), mirror, pod("p", "n1")]
    )
    assert {p.name: p.ignored_by_drain for p in snapshot.pods} == {
        "ds": True,
        "p": False,
        "static": True,
    }


def test_emptydir_and_requests_are_read() -> None:
    p = pod("c", "n1", cpu="1.5", memory="2G", spec={"volumes": [{"name": "v", "emptyDir": {}}]})
    loaded = cluster([node("n1"), p]).pods[0]
    assert (loaded.cpu, loaded.memory, loaded.empty_dir) == (1500, 2000000000, True)


def test_json_text_with_a_single_list_object() -> None:
    text = json.dumps({"kind": "List", "items": [node("n1")]})
    assert list(parse_snapshot(text).nodes) == ["n1"]


def test_multi_document_yaml_is_merged() -> None:
    text = "kind: Node\nmetadata: {name: a}\nstatus: {allocatable: {cpu: '1', memory: 1Gi}}\n---\n"
    text += "kind: Node\nmetadata: {name: b}\nstatus: {allocatable: {cpu: '1', memory: 1Gi}}\n"
    assert list(parse_snapshot(text).nodes) == ["a", "b"]


@pytest.mark.parametrize(
    ("operator", "values", "labels", "expected"),
    [
        ("In", ("a", "b"), {"k": "a"}, True),
        ("In", ("a", "b"), {"k": "c"}, False),
        ("In", ("a",), {}, False),
        ("NotIn", ("a",), {"k": "b"}, True),
        ("NotIn", ("a",), {"k": "a"}, False),
        ("NotIn", ("a",), {}, True),
        ("Exists", (), {"k": "x"}, True),
        ("Exists", (), {}, False),
        ("DoesNotExist", (), {}, True),
        ("DoesNotExist", (), {"k": "x"}, False),
        ("Gt", ("5",), {"k": "7"}, True),
        ("Lt", ("5",), {"k": "7"}, False),
        ("Gt", ("5",), {"k": "seven"}, False),
    ],
)
def test_requirement_operators(operator, values, labels, expected) -> None:
    assert Requirement("k", operator, values).matches(labels) is expected


def test_selector_combines_match_labels_and_expressions() -> None:
    selector = LabelSelector((("app", "web"),), (Requirement("tier", "NotIn", ("canary",)),))
    assert selector.matches({"app": "web", "tier": "prod"})
    assert not selector.matches({"app": "web", "tier": "canary"})
    assert not selector.matches({"app": "db"})
    assert LabelSelector().matches({"anything": "goes"})
