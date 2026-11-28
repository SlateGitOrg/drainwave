"""Greedy versus branch-and-bound versus brute force on small seeded clusters."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

from drainwave import synth
from drainwave.diagnose import BLOCKER, diagnose
from drainwave.model import Snapshot, snapshot_from_object
from drainwave.planner import PlanError, Planner, initial_state
from drainwave.simulate import simulate

MAX_ATTEMPTS = 200


@dataclass(frozen=True)
class BenchRow:
    seed: int
    nodes: int
    pods: int
    greedy: int
    exact: int
    brute: int
    clean: bool

    @property
    def gap(self) -> int:
        return self.greedy - self.brute


@dataclass
class BenchReport:
    max_parallel: int
    rows: list[BenchRow] = field(default_factory=list)

    @property
    def exact_matches_brute(self) -> int:
        return sum(1 for r in self.rows if r.exact == r.brute)

    @property
    def greedy_optimal(self) -> int:
        return sum(1 for r in self.rows if r.gap == 0)

    @property
    def all_clean(self) -> bool:
        return all(r.clean for r in self.rows)


def build_cluster(seed: int) -> tuple[int, Snapshot]:
    """First attempt for ``seed`` whose nodes can all be drained in some order."""
    for attempt in range(MAX_ATTEMPTS):
        snapshot = snapshot_from_object(synth.small_cluster(seed, attempt))
        if not snapshot.pods or any(f.severity == BLOCKER for f in diagnose(snapshot)):
            continue
        return attempt, snapshot
    raise RuntimeError(f"no drainable small cluster for seed {seed}")


def run_one(seed: int, max_parallel: int) -> BenchRow | None:
    _, snapshot = build_cluster(seed)
    options = {"max_parallel": max_parallel}
    nodes = list(snapshot.nodes)
    brute = Planner(snapshot, **options).brute_force(initial_state(snapshot), nodes)
    if brute is None:
        return None
    try:
        greedy = Planner(snapshot, algorithm="greedy", **options).plan()
        exact = Planner(snapshot, algorithm="exact", **options).plan()
    except PlanError:
        return None
    clean = simulate(snapshot, greedy).clean and simulate(snapshot, exact).clean
    return BenchRow(
        seed, len(nodes), len(snapshot.pods), len(greedy.waves), len(exact.waves), brute, clean
    )


def run_bench(clusters: int = 40, seed: int = 1, max_parallel: int = 3) -> BenchReport:
    report = BenchReport(max_parallel)
    candidate = seed
    while len(report.rows) < clusters:
        row = run_one(candidate, max_parallel)
        candidate += 1
        if row is not None:
            report.rows.append(row)
    return report


def format_report(report: BenchReport) -> str:
    rows = report.rows
    total = len(rows)
    lines = [
        f"clusters                       {total} ({min(r.nodes for r in rows)}-"
        f"{max(r.nodes for r in rows)} nodes, {min(r.pods for r in rows)}-"
        f"{max(r.pods for r in rows)} pods each)",
        f"max nodes per wave             {report.max_parallel}",
        f"branch-and-bound == brute      {report.exact_matches_brute}/{total}",
        f"greedy == optimal              {report.greedy_optimal}/{total}",
        f"greedy extra waves             {sum(r.gap for r in rows)} total, "
        f"worst {max(r.gap for r in rows)}",
        f"plans replayed with 0 x 429    {2 * sum(1 for r in rows if r.clean)}/{2 * total}",
        "",
        "optimal waves  clusters  greedy optimal  greedy +1  greedy +2 or more",
    ]
    by_optimum: dict[int, Counter[int]] = {}
    for row in rows:
        by_optimum.setdefault(row.brute, Counter())[min(row.gap, 2)] += 1
    for optimum in sorted(by_optimum):
        counts = by_optimum[optimum]
        lines.append(
            f"{optimum:>13}  {sum(counts.values()):>8}  {counts[0]:>14}  "
            f"{counts[1]:>9}  {counts[2]:>18}"
        )
    return "\n".join(lines)
