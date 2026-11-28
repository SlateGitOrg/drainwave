"""Find what would block or surprise a drain before any node is touched."""

from __future__ import annotations

from dataclasses import dataclass

from drainwave import pdb as pdb_math
from drainwave.fit import ClusterState, eviction_order
from drainwave.model import Pod, Snapshot

ZERO_BUDGET = "ZERO_BUDGET"
UNMANAGED_POD = "UNMANAGED_POD"
LOCAL_STORAGE = "LOCAL_STORAGE"
OVERLAPPING_PDB = "OVERLAPPING_PDB"
NO_FEASIBLE_NODE = "NO_FEASIBLE_NODE"
SINGLE_REPLICA_NO_PDB = "SINGLE_REPLICA_NO_PDB"

BLOCKER = "blocker"
WARNING = "warning"

_CODE_ORDER = (
    ZERO_BUDGET,
    UNMANAGED_POD,
    LOCAL_STORAGE,
    OVERLAPPING_PDB,
    NO_FEASIBLE_NODE,
    SINGLE_REPLICA_NO_PDB,
)


@dataclass(frozen=True)
class Finding:
    code: str
    severity: str
    kind: str
    namespace: str
    name: str
    reason: str
    nodes: tuple[str, ...]
    pods: int

    @property
    def subject(self) -> str:
        return f"{self.namespace}/{self.name}"

    def as_dict(self) -> dict[str, object]:
        return {
            "code": self.code,
            "severity": self.severity,
            "kind": self.kind,
            "subject": self.subject,
            "reason": self.reason,
            "nodes": list(self.nodes),
            "pods": self.pods,
        }


def _subject(snapshot: Snapshot, pod: Pod) -> tuple[str, str, str]:
    workload = snapshot.workload_of(pod)
    if workload is None:
        return "Pod", pod.namespace, pod.name
    return workload.kind, workload.namespace, workload.name


class _Collector:
    def __init__(self) -> None:
        self.groups: dict[tuple[str, str, str, str], tuple[str, set[str], int]] = {}

    def add(self, code: str, subject: tuple[str, str, str], reason: str, pod: Pod) -> None:
        key = (code, *subject)
        reason_kept, nodes, count = self.groups.get(key, (reason, set(), 0))
        assert pod.node_name is not None
        nodes.add(pod.node_name)
        self.groups[key] = (reason_kept, nodes, count + 1)

    def findings(self) -> list[Finding]:
        found = [
            Finding(
                code=code,
                severity=WARNING if code == SINGLE_REPLICA_NO_PDB else BLOCKER,
                kind=kind,
                namespace=namespace,
                name=name,
                reason=reason,
                nodes=tuple(sorted(nodes)),
                pods=count,
            )
            for (code, kind, namespace, name), (reason, nodes, count) in self.groups.items()
        ]
        found.sort(
            key=lambda f: (f.severity != BLOCKER, _CODE_ORDER.index(f.code), f.namespace, f.name)
        )
        return found


def diagnose(snapshot: Snapshot) -> list[Finding]:
    """Blockers (reason codes) and warnings for the whole cluster, one finding per workload."""
    collector = _Collector()
    state = ClusterState.from_snapshot(snapshot)
    statuses = pdb_math.evaluate_all(snapshot, state.all_pods())
    workload_pdbs: dict[tuple[str, str, str], set[str]] = {}
    pods = [p for p in snapshot.pods if not p.ignored_by_drain]
    for pod in pods:
        subject = _subject(snapshot, pod)
        selecting = pdb_math.selecting(snapshot, pod)
        workload_pdbs.setdefault(subject, set()).update(p.key for p in selecting)
        if pod.owner is None:
            collector.add(UNMANAGED_POD, subject, "no controller will recreate it", pod)
        if pod.empty_dir:
            collector.add(LOCAL_STORAGE, subject, "emptyDir data is lost on eviction", pod)
        if len(selecting) > 1:
            names = ", ".join(p.key for p in selecting)
            collector.add(
                OVERLAPPING_PDB, subject, f"selected by {len(selecting)} budgets: {names}", pod
            )
        if len(selecting) == 1:
            item = selecting[0]
            status = statuses[item.key]
            if status.disruptions_allowed == 0:
                reason = (
                    f"{item.key} allows 0 disruptions "
                    f"({status.current_healthy} healthy, {status.desired_healthy} desired)"
                )
                collector.add(ZERO_BUDGET, subject, reason, pod)
    _add_unplaceable(snapshot, state, collector)
    _add_single_replicas(snapshot, workload_pdbs, collector)
    return collector.findings()


def _add_unplaceable(snapshot: Snapshot, state: ClusterState, collector: _Collector) -> None:
    """Drain each node alone and report pods that have nowhere to go."""
    for node_name in state.nodes:
        trial = state.copy()
        trial.cordoned.add(node_name)
        evicted = eviction_order(trial.pods_on(node_name))
        for pod in evicted:
            trial.remove(pod)
        for pod in evicted:
            target = trial.place(pod)
            if target is None:
                reasons = trial.reasons(pod, exclude=[node_name])
                detail = ", ".join(f"{k} on {v}" for k, v in reasons.items())
                collector.add(
                    NO_FEASIBLE_NODE,
                    _subject(snapshot, pod),
                    f"no other node fits it when {node_name} drains ({detail})",
                    pod,
                )
            else:
                trial.add(pod, target)


def _add_single_replicas(
    snapshot: Snapshot, workload_pdbs: dict[tuple[str, str, str], set[str]], collector: _Collector
) -> None:
    for pod in snapshot.pods:
        if pod.ignored_by_drain or pod.owner is None:
            continue
        workload = snapshot.workload_of(pod)
        assert workload is not None
        if snapshot.replicas_of(workload) != 1:
            continue
        subject = (workload.kind, workload.namespace, workload.name)
        if not workload_pdbs.get(subject):
            collector.add(
                SINGLE_REPLICA_NO_PDB,
                subject,
                "one replica and no budget: drain means downtime",
                pod,
            )


def blocked_nodes(findings: list[Finding]) -> dict[str, list[str]]:
    """Nodes that host a pod with a blocker, mapped to the sorted blocker codes."""
    blocked: dict[str, set[str]] = {}
    for finding in findings:
        if finding.severity != BLOCKER:
            continue
        for node in finding.nodes:
            blocked.setdefault(node, set()).add(finding.code)
    return {node: sorted(codes) for node, codes in sorted(blocked.items())}
