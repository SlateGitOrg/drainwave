"""Replay a plan through a fake eviction API that enforces PodDisruptionBudgets."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from typing import Any

from drainwave import pdb as pdb_math
from drainwave.fit import ClusterState, eviction_order, replacement_of
from drainwave.model import Pod, Snapshot
from drainwave.planner import Plan, initial_state

OK = 200
TOO_MANY_REQUESTS = 429
SERVER_ERROR = 500


@dataclass(frozen=True)
class SimOptions:
    ready_delay: int = 30
    retry_interval: int = 5
    wave_timeout: int = 600
    upgrade_seconds: int = 180


@dataclass(frozen=True)
class Event:
    time: int
    wave: int
    kind: str
    subject: str
    detail: str = ""

    def as_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclass
class SimResult:
    events: list[Event] = field(default_factory=list)
    evictions: int = 0
    throttled: int = 0
    throttled_pdbs: dict[str, int] = field(default_factory=dict)
    min_headroom: dict[str, int] = field(default_factory=dict)
    violations: list[str] = field(default_factory=list)
    stalled: bool = False
    stalled_wave: int | None = None
    waves_completed: int = 0
    duration: int = 0

    @property
    def clean(self) -> bool:
        return not (self.throttled or self.violations or self.stalled)

    def as_dict(self) -> dict[str, Any]:
        return {
            "evictions": self.evictions,
            "throttled_429": self.throttled,
            "throttled_pdbs": dict(sorted(self.throttled_pdbs.items())),
            "min_headroom": dict(sorted(self.min_headroom.items())),
            "violations": self.violations,
            "stalled": self.stalled,
            "stalled_wave": self.stalled_wave,
            "waves_completed": self.waves_completed,
            "duration_seconds": self.duration,
            "events": [e.as_dict() for e in self.events],
        }


class EvictionAPI:
    """Mimics the API server's eviction subresource.

    It keeps its own ``disruptionsAllowed`` counter per budget: an approved eviction spends
    one, and the counter is recomputed from pod health when the controller syncs.
    """

    def __init__(self, snapshot: Snapshot, index: dict[str, tuple[str, ...]]) -> None:
        self.snapshot = snapshot
        self.index = index
        self.allowed: dict[str, int] = {}

    def sync(self, state: ClusterState) -> None:
        statuses = pdb_math.evaluate_all(self.snapshot, state.all_pods())
        self.allowed = {key: s.disruptions_allowed for key, s in statuses.items()}

    def evict(self, pod: Pod) -> tuple[int, str | None]:
        keys = self.index.get(pod.key, ())
        if len(keys) > 1:
            return SERVER_ERROR, keys[0]
        for key in keys:
            if self.allowed[key] < 1:
                return TOO_MANY_REQUESTS, key
        for key in keys:
            self.allowed[key] -= 1
        return OK, None


class _Run:
    def __init__(self, snapshot: Snapshot, plan: Plan, options: SimOptions) -> None:
        unknown = [n for w in plan.waves for n in w.nodes if n not in snapshot.nodes]
        if unknown:
            raise ValueError(f"plan names nodes that are not in the snapshot: {sorted(unknown)}")
        self.snapshot, self.plan, self.options = snapshot, plan, options
        self.state = initial_state(snapshot, len(plan.surge_nodes))
        self.api = EvictionAPI(snapshot, pdb_math.pdb_index(snapshot))
        self.api.sync(self.state)
        self.clock = 0
        self.wave = 0
        self.ready_at: dict[str, tuple[str, int]] = {}
        self.result = SimResult()
        statuses = pdb_math.evaluate_all(snapshot, self.state.all_pods())
        self.result.min_headroom = {k: s.headroom for k, s in statuses.items()}
        self.broken_at_start = {k for k, s in statuses.items() if s.headroom < 0}

    def log(self, kind: str, subject: str, detail: str = "") -> None:
        self.result.events.append(Event(self.clock, self.wave, kind, subject, detail))

    # ------------------------------------------------------------------ time

    def advance(self, until: int) -> None:
        while True:
            due = sorted((t, key) for key, (_, t) in self.ready_at.items() if t <= until)
            if not due:
                break
            when, key = due[0]
            self.clock = max(self.clock, when)
            node, _ = self.ready_at.pop(key)
            pod = self.state.placed[node][key]
            self.state.placed[node][key] = dataclasses.replace(pod, ready=True)
            self.log("ready", key, node)
            self.api.sync(self.state)
            self.schedule_pending()
        self.clock = max(self.clock, until)
        self.schedule_pending()

    def schedule_pending(self) -> None:
        for key in sorted(self.state.pending):
            pod = self.state.pending[key]
            target = self.state.place(pod)
            if target is None:
                continue
            del self.state.pending[key]
            self.state.add(pod, target)
            self.ready_at[key] = (target, self.clock + self.options.ready_delay)
            self.log("scheduled", key, target)

    def settled(self) -> bool:
        return not self.state.pending and not self.ready_at

    # ------------------------------------------------------------------ checks

    def observe(self) -> None:
        statuses = pdb_math.evaluate_all(self.snapshot, self.state.all_pods())
        for key, status in statuses.items():
            self.result.min_headroom[key] = min(self.result.min_headroom[key], status.headroom)
            if status.headroom < 0 and key not in self.broken_at_start:
                self.result.violations.append(
                    f"t={self.clock} wave {self.wave}: {key} has {status.current_healthy} "
                    f"healthy, needs {status.desired_healthy}"
                )

    # ------------------------------------------------------------------ waves

    def stall(self, reason: str) -> None:
        self.result.stalled = True
        self.result.stalled_wave = self.wave
        self.log("stalled", f"wave {self.wave}", reason)

    def complete_eviction(self, pod: Pod) -> None:
        source = pod.node_name
        assert source is not None
        self.state.remove(pod)
        self.log("evict", pod.key, source)
        self.result.evictions += 1
        replacement = replacement_of(pod)
        target = self.state.place(replacement)
        if target is None:
            self.state.pending[pod.key] = replacement
            self.log("unschedulable", pod.key, "no node fits the replacement")
        else:
            self.state.add(replacement, target)
            self.ready_at[pod.key] = (target, self.clock + self.options.ready_delay)
            self.log("scheduled", pod.key, target)
        self.observe()

    def evict_all(self, pods: list[Pod], started: int) -> bool:
        """Issue every eviction, then retry the refused ones each interval, like kubectl drain."""
        todo = pods
        while todo:
            refused: list[tuple[Pod, str]] = []
            for pod in todo:
                status, key = self.api.evict(pod)
                if status == OK:
                    self.complete_eviction(pod)
                    continue
                assert key is not None
                if status == SERVER_ERROR:
                    self.log("error-500", pod.key, f"selected by several budgets, first {key}")
                    self.stall("eviction API refused a pod with overlapping budgets")
                    return False
                self.result.throttled += 1
                self.result.throttled_pdbs[key] = self.result.throttled_pdbs.get(key, 0) + 1
                self.log("429", pod.key, key)
                refused.append((pod, key))
            todo = [pod for pod, _ in refused]
            if not todo:
                break
            if self.clock - started >= self.options.wave_timeout:
                budgets = sorted({key for _, key in refused})
                self.stall(
                    f"{len(todo)} evictions still refused after {self.options.wave_timeout}s "
                    f"by {', '.join(budgets)}"
                )
                return False
            self.advance(self.clock + self.options.retry_interval)
        return True

    def run_wave(self, index: int, nodes: tuple[str, ...]) -> bool:
        self.wave = index
        started = self.clock
        self.state.cordoned |= set(nodes)
        self.log("wave-start", ",".join(nodes), "cordoned")
        pods = eviction_order(p for n in nodes for p in self.state.placed[n].values())
        if not self.evict_all(pods, started):
            return False
        while not self.settled():
            if self.clock - started >= self.options.wave_timeout + self.options.ready_delay:
                self.stall("replacement pods never became ready")
                return False
            upcoming = [t for _, t in self.ready_at.values()]
            self.advance(min(upcoming) if upcoming else self.clock + self.options.retry_interval)
        self.advance(self.clock + self.options.upgrade_seconds)
        self.state.cordoned -= set(nodes)
        reopened = {
            n: dataclasses.replace(self.state.nodes[n], unschedulable=False)
            for n in nodes
            if self.state.nodes[n].unschedulable
        }
        if reopened:
            self.state.nodes = {**self.state.nodes, **reopened}
        self.log("wave-done", ",".join(nodes), f"{self.clock - started}s")
        self.api.sync(self.state)
        return True


def simulate(snapshot: Snapshot, plan: Plan, options: SimOptions | None = None) -> SimResult:
    """Replay every wave of ``plan`` and record a timeline plus the PDB invariant checks."""
    run = _Run(snapshot, plan, options or SimOptions())
    for wave in plan.waves:
        if not run.run_wave(wave.index, wave.nodes):
            break
        run.result.waves_completed += 1
    run.result.duration = run.clock
    return run.result
