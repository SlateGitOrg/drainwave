"""PodDisruptionBudget evaluation, following the Kubernetes disruption controller."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from drainwave.model import PDB, Pod, Snapshot


@dataclass(frozen=True)
class PDBStatus:
    pdb: PDB
    matched: int
    expected: int
    desired_healthy: int
    current_healthy: int

    @property
    def disruptions_allowed(self) -> int:
        return max(0, self.current_healthy - self.desired_healthy)

    @property
    def headroom(self) -> int:
        """``currentHealthy - desiredHealthy``; negative when the budget is already violated."""
        return self.current_healthy - self.desired_healthy


def selects(pdb: PDB, pod: Pod) -> bool:
    """A budget selects pods of its own namespace; a missing selector selects nothing."""
    return (
        pdb.selector is not None
        and pod.namespace == pdb.namespace
        and pdb.selector.matches(pod.labels)
    )


def scaled_value(value: int | str, total: int, *, round_up: bool = True) -> int:
    """Resolve an int-or-percent against ``total``; percentages round up by default."""
    if isinstance(value, int):
        return value
    percent = int(value.rstrip("%"))
    product = percent * total
    return -((-product) // 100) if round_up else product // 100


def expected_count(snapshot: Snapshot, matched: list[Pod]) -> int:
    """Sum of the owning controllers' replicas.

    A pod without a known controller scale counts as one, so budgets on bare pods or on
    controllers missing from the snapshot still evaluate (the real controller reports an
    error and allows no disruptions in that case).
    """
    replicas: dict[str, int] = {}
    counted: dict[str, int] = {}
    singles = 0
    for pod in matched:
        workload = snapshot.workload_of(pod)
        if workload is None:
            singles += 1
            continue
        scale = snapshot.replicas_of(workload)
        key = f"{workload.kind}/{workload.key}"
        if scale is None:
            counted[key] = counted.get(key, 0) + 1
        else:
            replicas[key] = scale
    return sum(replicas.values()) + sum(counted.values()) + singles


def evaluate(snapshot: Snapshot, pdb: PDB, pods: Iterable[Pod]) -> PDBStatus:
    """Evaluate one budget against the pods currently in the cluster."""
    matched = [pod for pod in pods if selects(pdb, pod)]
    healthy = sum(1 for pod in matched if pod.ready)
    if pdb.min_available is not None:
        if isinstance(pdb.min_available, int):
            expected = len(matched)
            desired = pdb.min_available
        else:
            expected = expected_count(snapshot, matched)
            desired = scaled_value(pdb.min_available, expected)
    else:
        assert pdb.max_unavailable is not None
        expected = expected_count(snapshot, matched)
        desired = expected - scaled_value(pdb.max_unavailable, expected)
    return PDBStatus(pdb, len(matched), expected, max(0, desired), healthy)


def evaluate_all(snapshot: Snapshot, pods: Iterable[Pod]) -> dict[str, PDBStatus]:
    """Status of every budget in the snapshot, keyed by ``namespace/name``."""
    by_namespace: dict[str, list[Pod]] = {}
    for pod in pods:
        by_namespace.setdefault(pod.namespace, []).append(pod)
    return {
        pdb.key: evaluate(snapshot, pdb, by_namespace.get(pdb.namespace, ()))
        for pdb in snapshot.pdbs
    }


def selecting(snapshot: Snapshot, pod: Pod) -> list[PDB]:
    return [pdb for pdb in snapshot.pdbs if selects(pdb, pod)]


def pdb_index(snapshot: Snapshot) -> dict[str, tuple[str, ...]]:
    """Pod key -> keys of the budgets selecting it. Evicted pods keep their labels, so the
    index stays valid while pods move."""
    return {
        pod.key: tuple(p.key for p in selecting(snapshot, pod))
        for pod in snapshot.pods
        if not pod.ignored_by_drain
    }
