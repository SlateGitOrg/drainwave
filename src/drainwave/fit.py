"""A compact scheduler filter used to re-place evicted pods, and the mutable cluster state."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable

from drainwave.model import HOSTNAME_KEY, Node, Pod, PodAffinityTerm, Snapshot, Toleration

# Filter reasons, in the order the filter checks them.
CORDONED = "cordoned"
TAINT = "taint"
NODE_SELECTOR = "node-selector"
NODE_AFFINITY = "node-affinity"
CPU = "cpu"
MEMORY = "memory"
PODS = "pod-count"
ANTI_AFFINITY = "anti-affinity"


class ClusterState:
    """Pods placed on nodes plus the set of nodes closed to new pods.

    DaemonSet and mirror pods are left out: ``kubectl drain --ignore-daemonsets`` skips them
    and they are not rescheduled, so they neither move nor count against capacity here.
    """

    def __init__(self, nodes: dict[str, Node]) -> None:
        self.nodes = nodes
        self.placed: dict[str, dict[str, Pod]] = {name: {} for name in nodes}
        self.cordoned: set[str] = set()
        self.pending: dict[str, Pod] = {}
        self._anti: dict[str, Pod] = {}
        self._cpu = dict.fromkeys(nodes, 0)
        self._memory = dict.fromkeys(nodes, 0)

    @classmethod
    def from_snapshot(cls, snapshot: Snapshot) -> ClusterState:
        state = cls(dict(snapshot.nodes))
        for pod in snapshot.pods:
            if not pod.ignored_by_drain and pod.node_name is not None:
                state.add(pod, pod.node_name)
        return state

    def copy(self) -> ClusterState:
        clone = ClusterState(self.nodes)
        clone.placed = {name: dict(pods) for name, pods in self.placed.items()}
        clone.cordoned = set(self.cordoned)
        clone.pending = dict(self.pending)
        clone._anti = dict(self._anti)
        clone._cpu = dict(self._cpu)
        clone._memory = dict(self._memory)
        return clone

    def add_node(self, node: Node) -> None:
        self.nodes = {**self.nodes, node.name: node}
        self.placed[node.name] = {}
        self._cpu[node.name] = 0
        self._memory[node.name] = 0

    def add(self, pod: Pod, node_name: str) -> None:
        placed = dataclasses.replace(pod, node_name=node_name)
        self.placed[node_name][pod.key] = placed
        self._cpu[node_name] += pod.cpu
        self._memory[node_name] += pod.memory
        if placed.anti_affinity:
            self._anti[pod.key] = placed

    def remove(self, pod: Pod) -> Pod:
        assert pod.node_name is not None
        removed = self.placed[pod.node_name].pop(pod.key)
        self._cpu[pod.node_name] -= removed.cpu
        self._memory[pod.node_name] -= removed.memory
        self._anti.pop(pod.key, None)
        return removed

    def pods_on(self, node_name: str) -> list[Pod]:
        return sorted(self.placed[node_name].values(), key=lambda p: p.key)

    def all_pods(self) -> list[Pod]:
        pods = [p for placed in self.placed.values() for p in placed.values()]
        return sorted([*pods, *self.pending.values()], key=lambda p: p.key)

    def used_cpu(self, node_name: str) -> int:
        return self._cpu[node_name]

    def used_memory(self, node_name: str) -> int:
        return self._memory[node_name]

    def signature(self) -> tuple[tuple[str, str], ...]:
        """Placement fingerprint for memoising search states."""
        return tuple(sorted((key, name) for name, pods in self.placed.items() for key in pods))

    # ----------------------------------------------------------------- filtering

    def filter_reason(self, pod: Pod, node_name: str) -> str | None:
        """Why ``pod`` cannot be placed on ``node_name``; ``None`` if it can."""
        node = self.nodes[node_name]
        if node.unschedulable or node_name in self.cordoned:
            return CORDONED
        if not _tolerates_all(pod.tolerations, node):
            return TAINT
        if any(node.labels.get(k) != v for k, v in pod.node_selector.items()):
            return NODE_SELECTOR
        if pod.node_affinity and not any(
            t.matches(node.labels, node.name) for t in pod.node_affinity
        ):
            return NODE_AFFINITY
        if self._cpu[node_name] + pod.cpu > node.cpu:
            return CPU
        if self._memory[node_name] + pod.memory > node.memory:
            return MEMORY
        if len(self.placed[node_name]) + 1 > node.pods:
            return PODS
        if self._anti_affinity_conflict(pod, node):
            return ANTI_AFFINITY
        return None

    def _domain_pods(self, node: Node, topology_key: str) -> Iterable[Pod]:
        value = _topology_value(node, topology_key)
        if value is None:
            return
        for name, other in self.nodes.items():
            if _topology_value(other, topology_key) == value:
                yield from self.placed[name].values()

    def _anti_affinity_conflict(self, pod: Pod, node: Node) -> bool:
        for term in pod.anti_affinity:
            for other in self._domain_pods(node, term.topology_key):
                if other.key != pod.key and _term_selects(term, pod, other):
                    return True
        # Symmetry: pods already running may refuse the incoming pod.
        for other in self._anti.values():
            if other.key == pod.key or other.node_name is None:
                continue
            for term in other.anti_affinity:
                if not _term_selects(term, other, pod):
                    continue
                here = _topology_value(node, term.topology_key)
                if here is not None and here == _topology_value(
                    self.nodes[other.node_name], term.topology_key
                ):
                    return True
        return False

    def score(self, pod: Pod, node_name: str) -> int:
        """Least-allocated score in percent after placing ``pod`` (higher is emptier)."""
        node = self.nodes[node_name]
        cpu_free = (node.cpu - self._cpu[node_name] - pod.cpu) * 100 // max(node.cpu, 1)
        memory_free = (
            (node.memory - self._memory[node_name] - pod.memory) * 100 // max(node.memory, 1)
        )
        return (cpu_free + memory_free) // 2

    def place(self, pod: Pod) -> str | None:
        """Best feasible node: highest least-allocated score, lowest name on ties."""
        best: tuple[int, str] | None = None
        for name in self.nodes:
            if self.filter_reason(pod, name) is not None:
                continue
            candidate = (-self.score(pod, name), name)
            if best is None or candidate < best:
                best = candidate
        return None if best is None else best[1]

    def reasons(self, pod: Pod, *, exclude: Iterable[str] = ()) -> dict[str, int]:
        """Count of nodes rejected per reason, for explaining a failed placement."""
        skipped = set(exclude)
        counts: dict[str, int] = {}
        for name in self.nodes:
            if name in skipped:
                continue
            reason = self.filter_reason(pod, name)
            if reason is not None:
                counts[reason] = counts.get(reason, 0) + 1
        return dict(sorted(counts.items()))


def _topology_value(node: Node, key: str) -> str | None:
    if key == HOSTNAME_KEY:
        return node.labels.get(HOSTNAME_KEY, node.name)
    return node.labels.get(key)


def _term_selects(term: PodAffinityTerm, owner: Pod, candidate: Pod) -> bool:
    namespaces = term.namespaces or (owner.namespace,)
    if term.selector is None:
        return False
    return candidate.namespace in namespaces and term.selector.matches(candidate.labels)


def _tolerates_all(tolerations: tuple[Toleration, ...], node: Node) -> bool:
    for taint in node.taints:
        if taint.effect not in ("NoSchedule", "NoExecute"):
            continue
        if not any(t.tolerates(taint) for t in tolerations):
            return False
    return True


def eviction_order(pods: Iterable[Pod]) -> list[Pod]:
    """Largest requests first, then name: the order the executor evicts and replaces pods."""
    return sorted(pods, key=lambda p: (-p.cpu, -p.memory, p.key))


def replacement_of(pod: Pod) -> Pod:
    """The pod a controller creates after ``pod`` is evicted: same spec, not yet scheduled."""
    return dataclasses.replace(pod, node_name=None, ready=False, generation=pod.generation + 1)
