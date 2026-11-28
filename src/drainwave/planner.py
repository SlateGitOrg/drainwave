"""Wave planning: greedy, exact branch-and-bound and brute-force enumeration."""

from __future__ import annotations

import dataclasses
import math
from dataclasses import dataclass
from itertools import combinations
from typing import Any

from drainwave import pdb as pdb_math
from drainwave.diagnose import Finding, blocked_nodes, diagnose
from drainwave.fit import ClusterState, eviction_order, replacement_of
from drainwave.model import HOSTNAME_KEY, ZONE_KEY, Node, Snapshot

MODES = ("reboot", "replace")
ALGORITHMS = ("auto", "greedy", "exact")
EXACT_NODE_LIMIT = 12
STUCK = "STUCK"


class PlanError(Exception):
    """Base class for planning failures."""


class PlanBlockedError(PlanError):
    def __init__(self, findings: list[Finding]) -> None:
        self.findings = findings
        blockers = [f for f in findings if f.severity == "blocker"]
        super().__init__(
            f"{len(blockers)} blockers stop a drain; fix them or pass --allow-blocked skip"
        )


class PlanStuckError(PlanError):
    def __init__(self, nodes: list[str], reasons: dict[str, str]) -> None:
        self.nodes = nodes
        self.reasons = reasons
        super().__init__("no remaining node can be drained: " + ", ".join(nodes))


@dataclass(frozen=True)
class Move:
    pod: str
    source: str
    target: str


@dataclass(frozen=True)
class WaveResult:
    nodes: tuple[str, ...]
    moves: tuple[Move, ...]
    tightest_pdb: str | None
    remaining_budget: int | None
    state: ClusterState


@dataclass(frozen=True)
class Wave:
    index: int
    nodes: tuple[str, ...]
    moves: tuple[Move, ...]
    tightest_pdb: str | None
    remaining_budget: int | None

    @property
    def evictions(self) -> int:
        return len(self.moves)


@dataclass(frozen=True)
class Skipped:
    node: str
    reasons: tuple[str, ...]
    detail: str = ""


@dataclass(frozen=True)
class Plan:
    mode: str
    surge_nodes: tuple[str, ...]
    max_parallel: int
    algorithm: str
    proved_optimal: bool | None
    waves: tuple[Wave, ...]
    skipped: tuple[Skipped, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "surge_nodes": list(self.surge_nodes),
            "max_parallel": self.max_parallel,
            "algorithm": self.algorithm,
            "proved_optimal": self.proved_optimal,
            "waves": [
                {
                    "wave": w.index,
                    "nodes": list(w.nodes),
                    "evictions": w.evictions,
                    "tightest_pdb": w.tightest_pdb,
                    "remaining_budget": w.remaining_budget,
                    "moves": [{"pod": m.pod, "from": m.source, "to": m.target} for m in w.moves],
                }
                for w in self.waves
            ],
            "skipped": [
                {"node": s.node, "reasons": list(s.reasons), "detail": s.detail}
                for s in self.skipped
            ],
        }

    @classmethod
    def manual(cls, waves: list[list[str]], *, mode: str = "reboot") -> Plan:
        """A plan written by hand (for replaying a naive drain order)."""
        built = tuple(Wave(i, tuple(sorted(w)), (), None, None) for i, w in enumerate(waves, 1))
        return cls(mode, (), len(max(waves, key=len)), "manual", None, built, ())


def plan_from_dict(data: dict[str, Any]) -> Plan:
    """Rebuild the parts of a plan that a replay needs from its JSON form."""
    waves = tuple(
        Wave(
            int(w["wave"]), tuple(w["nodes"]), (), w.get("tightest_pdb"), w.get("remaining_budget")
        )
        for w in data["waves"]
    )
    skipped = tuple(
        Skipped(s["node"], tuple(s["reasons"]), s.get("detail", ""))
        for s in data.get("skipped", ())
    )
    return Plan(
        data.get("mode", "reboot"),
        tuple(data.get("surge_nodes", ())),
        int(data.get("max_parallel", 1)),
        data.get("algorithm", "manual"),
        data.get("proved_optimal"),
        waves,
        skipped,
    )


def make_surge_nodes(snapshot: Snapshot, count: int) -> list[Node]:
    """Empty extra nodes shaped like the first untainted node, spread over the zones."""
    if count <= 0:
        return []
    template = next((n for n in snapshot.nodes.values() if not n.taints), None)
    template = template or next(iter(snapshot.nodes.values()))
    zones = sorted({n.zone for n in snapshot.nodes.values() if n.zone}) or [""]
    surge = []
    for i in range(count):
        name = f"surge-{i + 1}"
        labels = {k: v for k, v in template.labels.items() if k != HOSTNAME_KEY}
        labels[HOSTNAME_KEY] = name
        zone = zones[i % len(zones)]
        if zone:
            labels[ZONE_KEY] = zone
        surge.append(Node(name, labels, (), False, template.cpu, template.memory, template.pods))
    return surge


def initial_state(snapshot: Snapshot, surge_nodes: int = 0) -> ClusterState:
    """Cluster state before wave 1. ``--mode replace`` differs from ``reboot`` only by the
    ``surge_nodes`` spare empty nodes added here; a drained node is reopened empty in both."""
    state = ClusterState.from_snapshot(snapshot)
    for node in make_surge_nodes(snapshot, surge_nodes):
        state.add_node(node)
    return state


class Planner:
    def __init__(
        self,
        snapshot: Snapshot,
        *,
        mode: str = "reboot",
        surge_nodes: int = 0,
        max_parallel: int = 3,
        allow_blocked: str = "error",
        algorithm: str = "auto",
        search_budget: int = 5000,
    ) -> None:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        if algorithm not in ALGORITHMS:
            raise ValueError(f"algorithm must be one of {ALGORITHMS}")
        if allow_blocked not in ("error", "skip"):
            raise ValueError("allow_blocked must be 'error' or 'skip'")
        if mode == "reboot" and surge_nodes:
            raise ValueError("--surge-nodes needs --mode replace")
        if max_parallel < 1 or surge_nodes < 0:
            raise ValueError("max_parallel must be >= 1 and surge_nodes >= 0")
        self.snapshot = snapshot
        self.mode = mode
        self.surge_count = surge_nodes
        self.max_parallel = max_parallel
        self.allow_blocked = allow_blocked
        self.algorithm = algorithm
        self.search_budget = search_budget
        self.calls = 0
        self.exhausted = False
        self.pdb_keys = pdb_math.pdb_index(snapshot)

    # ------------------------------------------------------------------ one wave

    def budgets(self, state: ClusterState) -> dict[str, int]:
        statuses = pdb_math.evaluate_all(self.snapshot, state.all_pods())
        return {key: status.disruptions_allowed for key, status in statuses.items()}

    def try_wave(
        self, state: ClusterState, budgets: dict[str, int], nodes: tuple[str, ...]
    ) -> WaveResult | str:
        """Drain ``nodes`` together; a failure reason string if the wave is not allowed."""
        self.calls += 1
        pods = eviction_order(p for n in nodes for p in state.placed[n].values())
        counts: dict[str, int] = {}
        for pod in pods:
            keys = self.pdb_keys.get(pod.key, ())
            if len(keys) > 1:
                return f"{pod.key} is selected by {len(keys)} budgets"
            for key in keys:
                counts[key] = counts.get(key, 0) + 1
        for key in sorted(counts):
            if counts[key] > budgets[key]:
                return f"{key} allows {budgets[key]} disruptions, wave needs {counts[key]}"
        trial = state.copy()
        trial.cordoned |= set(nodes)
        moves = []
        for pod in pods:
            source = pod.node_name
            assert source is not None
            trial.remove(pod)
            replacement = replacement_of(pod)
            target = trial.place(replacement)
            if target is None:
                return f"{pod.key} has no node to move to"
            trial.add(dataclasses.replace(replacement, ready=True), target)
            moves.append(Move(pod.key, source, target))
        trial.cordoned -= set(nodes)
        reopened = {
            n: dataclasses.replace(trial.nodes[n], unschedulable=False)
            for n in nodes
            if trial.nodes[n].unschedulable
        }
        if reopened:
            trial.nodes = {**trial.nodes, **reopened}
        tightest, remaining = None, None
        for key in sorted(counts):
            left = budgets[key] - counts[key]
            if remaining is None or left < remaining:
                tightest, remaining = key, left
        return WaveResult(nodes, tuple(moves), tightest, remaining, trial)

    # ------------------------------------------------------------------ greedy

    def _difficulty(self, state: ClusterState, budgets: dict[str, int], node: str) -> tuple:
        pods = state.pods_on(node)
        tight = sum(1 for p in pods if any(budgets[k] <= 1 for k in self.pdb_keys.get(p.key, ())))
        return (-tight, -len(pods), -state.used_cpu(node), node)

    def greedy(
        self, state: ClusterState, nodes: list[str]
    ) -> tuple[list[WaveResult], dict[str, str]]:
        """Most-constrained node first, then pack further nodes while the wave stays valid."""
        remaining = list(nodes)
        results: list[WaveResult] = []
        while remaining:
            budgets = self.budgets(state)
            remaining.sort(key=lambda n: self._difficulty(state, budgets, n))
            current: WaveResult | None = None
            reasons: dict[str, str] = {}
            for node in remaining:
                outcome = self.try_wave(state, budgets, (node,))
                if isinstance(outcome, str):
                    reasons[node] = outcome
                else:
                    current = outcome
                    break
            if current is None:
                return results, reasons
            wave = list(current.nodes)
            for node in remaining:
                if node in wave or len(wave) >= self.max_parallel:
                    continue
                outcome = self.try_wave(state, budgets, tuple(sorted([*wave, node])))
                if not isinstance(outcome, str):
                    current = outcome
                    wave = list(outcome.nodes)
            results.append(current)
            state = current.state
            remaining = [n for n in remaining if n not in current.nodes]
        return results, {}

    # ------------------------------------------------------------------ exact

    def exact(
        self, state: ClusterState, nodes: list[str], bound: int
    ) -> tuple[list[WaveResult] | None, bool]:
        """Branch and bound for a plan with fewer than ``bound`` waves.

        Returns the best sequence found (``None`` if none beats ``bound``) and whether the
        search finished, which proves that nothing better exists.
        """
        best_count = bound
        best: list[WaveResult] | None = None
        seen: dict[tuple, int] = {}
        start_calls = self.calls
        limit = self.search_budget
        self.exhausted = False

        def search(
            current: ClusterState, remaining: frozenset[str], depth: int, trail: list[WaveResult]
        ) -> None:
            nonlocal best_count, best
            if self.exhausted:
                return
            if not remaining:
                if depth < best_count:
                    best_count, best = depth, list(trail)
                return
            if depth + math.ceil(len(remaining) / self.max_parallel) >= best_count:
                return
            fingerprint = (remaining, current.signature())
            if seen.get(fingerprint, best_count + 1) <= depth:
                return
            seen[fingerprint] = depth
            budgets = self.budgets(current)
            ordered = sorted(remaining)
            for size in range(min(self.max_parallel, len(ordered)), 0, -1):
                after = len(ordered) - size
                if depth + 1 + math.ceil(after / self.max_parallel) >= best_count:
                    continue
                for combo in combinations(ordered, size):
                    if self.calls - start_calls > limit:
                        self.exhausted = True
                        return
                    outcome = self.try_wave(current, budgets, combo)
                    if isinstance(outcome, str):
                        continue
                    trail.append(outcome)
                    search(outcome.state, remaining - set(combo), depth + 1, trail)
                    trail.pop()

        search(state, frozenset(nodes), 0, [])
        return best, not self.exhausted

    def brute_force(self, state: ClusterState, nodes: list[str]) -> int | None:
        """Fewest waves over every ordered partition of ``nodes``; no pruning, no memo."""
        best: int | None = None

        def search(current: ClusterState, remaining: list[str], depth: int) -> None:
            nonlocal best
            if not remaining:
                if best is None or depth < best:
                    best = depth
                return
            budgets = self.budgets(current)
            for size in range(1, min(self.max_parallel, len(remaining)) + 1):
                for combo in combinations(remaining, size):
                    outcome = self.try_wave(current, budgets, combo)
                    if isinstance(outcome, str):
                        continue
                    rest = [n for n in remaining if n not in combo]
                    search(outcome.state, rest, depth + 1)

        search(state, sorted(nodes), 0)
        return best

    # ------------------------------------------------------------------ driver

    def plan(self) -> Plan:
        findings = diagnose(self.snapshot)
        blocked = blocked_nodes(findings)
        if blocked and self.allow_blocked == "error":
            raise PlanBlockedError(findings)
        skipped = [Skipped(n, tuple(codes)) for n, codes in blocked.items()]
        nodes = [n for n in self.snapshot.nodes if n not in blocked]
        state = initial_state(self.snapshot, self.surge_count)
        results, stuck = self.greedy(state, nodes)
        algorithm = "greedy"
        proved: bool | None = None
        use_exact = self.algorithm == "exact" or (
            self.algorithm == "auto" and len(nodes) <= EXACT_NODE_LIMIT
        )
        if use_exact and nodes:
            algorithm = "exact"
            bound = len(nodes) + 1 if stuck else len(results)
            lower = math.ceil(len(nodes) / self.max_parallel)
            if not stuck and len(results) == lower:
                proved = True
            else:
                better, finished = self.exact(state, nodes, bound)
                if better is not None:
                    results, stuck = better, {}
                    proved = finished
                else:
                    proved = finished and not stuck
        if stuck:
            if self.allow_blocked == "error":
                raise PlanStuckError(sorted(stuck), stuck)
            skipped.extend(Skipped(n, (STUCK,), stuck[n]) for n in sorted(stuck))
            stuck_nodes = set(stuck)
            drained = {n for r in results for n in r.nodes}
            skipped.extend(
                Skipped(n, (STUCK,), "left behind by a stuck wave order")
                for n in nodes
                if n not in drained and n not in stuck_nodes
            )
        waves = tuple(
            Wave(i, r.nodes, r.moves, r.tightest_pdb, r.remaining_budget)
            for i, r in enumerate(results, 1)
        )
        skipped.sort(key=lambda s: s.node)
        return Plan(
            self.mode,
            tuple(n.name for n in make_surge_nodes(self.snapshot, self.surge_count)),
            self.max_parallel,
            algorithm,
            proved,
            waves,
            tuple(skipped),
        )


def plan_cluster(snapshot: Snapshot, **options: Any) -> Plan:
    return Planner(snapshot, **options).plan()
