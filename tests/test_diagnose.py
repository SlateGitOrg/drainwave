from __future__ import annotations

from drainwave import diagnose as dx
from helpers import cluster, deployment, node, pdb, pod, web


def test_seed7_reports_exactly_the_planted_findings(seed7) -> None:
    found = [(f.code, f.subject, f.severity) for f in dx.diagnose(seed7)]
    assert found == [
        ("ZERO_BUDGET", "billing/rating-engine", "blocker"),
        ("UNMANAGED_POD", "ops/debug-shell", "blocker"),
        ("LOCAL_STORAGE", "analytics/report-cache", "blocker"),
        ("OVERLAPPING_PDB", "search/search", "blocker"),
        ("NO_FEASIBLE_NODE", "analytics/gpu-inference", "blocker"),
        ("SINGLE_REPLICA_NO_PDB", "ops/cron-runner", "warning"),
    ]


def test_seed7_blocked_nodes_are_where_the_planted_pods_live(seed7) -> None:
    blocked = dx.blocked_nodes(dx.diagnose(seed7))
    assert set(blocked) == {"worker-a1", "worker-a2", "worker-c1", "worker-c2"}
    assert blocked["worker-c1"] == ["UNMANAGED_POD"]
    assert blocked["worker-c2"] == ["NO_FEASIBLE_NODE"]


def test_findings_serialise_with_namespace_and_name(seed7) -> None:
    first = dx.diagnose(seed7)[0].as_dict()
    assert first["code"] == "ZERO_BUDGET"
    assert first["subject"] == "billing/rating-engine"
    assert first["nodes"] == ["worker-a1", "worker-a2"]


def test_a_healthy_cluster_has_nothing_to_report() -> None:
    items = [
        node("n1"),
        node("n2"),
        *web("api", ["n1", "n2"]),
        pdb("api", "api", max_unavailable=1),
    ]
    assert dx.diagnose(cluster(items)) == []


def test_daemonset_pods_are_ignored() -> None:
    ds = {
        "kind": "DaemonSet",
        "metadata": {"name": "agent", "namespace": "app"},
        "spec": {},
    }
    agent = pod("agent-1", "n1", app="agent", owner=("DaemonSet", "agent"))
    agent["spec"]["volumes"] = [{"name": "scratch", "emptyDir": {}}]
    assert dx.diagnose(cluster([node("n1"), node("n2"), ds, agent])) == []


def test_emptydir_pod_is_local_storage() -> None:
    items = [node("n1"), node("n2"), *deployment("cache", 2)]
    for i, target in enumerate(("n1", "n2")):
        p = pod(f"cache-{i}", target, app="cache", owner=("ReplicaSet", "cache-rs"))
        p["spec"]["volumes"] = [{"name": "scratch", "emptyDir": {}}]
        items.append(p)
    items.append(pdb("cache", "cache", max_unavailable=1))
    findings = dx.diagnose(cluster(items))
    assert [f.code for f in findings] == ["LOCAL_STORAGE"]
    assert findings[0].pods == 2


def test_single_replica_with_a_pdb_is_not_warned() -> None:
    items = [node("n1"), node("n2"), *web("solo", ["n1"]), pdb("solo", "solo", max_unavailable=1)]
    assert dx.diagnose(cluster(items)) == []


def test_pod_with_nowhere_to_go_is_reported_with_the_filter_reason() -> None:
    items = [node("n1", cpu="1"), node("n2", cpu="1"), *web("big", ["n1", "n2"], cpu="900m")]
    items.append(pdb("big", "big", max_unavailable=1))
    findings = dx.diagnose(cluster(items))
    assert {f.code for f in findings} == {"NO_FEASIBLE_NODE"}
    assert "cpu" in findings[0].reason
