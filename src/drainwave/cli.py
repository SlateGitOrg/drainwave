"""Command line interface: diagnose, plan, simulate, synth and bench."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from drainwave import pdb as pdb_math
from drainwave import synth
from drainwave.bench import format_report, run_bench
from drainwave.diagnose import BLOCKER, Finding, blocked_nodes, diagnose
from drainwave.fit import ClusterState
from drainwave.model import QuantityError, Snapshot, SnapshotError, load_snapshot
from drainwave.planner import (
    ALGORITHMS,
    MODES,
    Plan,
    PlanBlockedError,
    PlanError,
    Planner,
    PlanStuckError,
    plan_from_dict,
)
from drainwave.simulate import SimOptions, SimResult, simulate


def render_table(headers: Sequence[str], rows: Sequence[Sequence[object]]) -> str:
    cells = [[str(c) for c in row] for row in rows]
    widths = [
        max(len(h), *(len(r[i]) for r in cells)) if cells else len(h) for i, h in enumerate(headers)
    ]
    lines = ["  ".join(h.ljust(w) for h, w in zip(headers, widths, strict=True)).rstrip()]
    lines.append("  ".join("-" * w for w in widths))
    for row in cells:
        lines.append("  ".join(c.ljust(w) for c, w in zip(row, widths, strict=True)).rstrip())
    return "\n".join(lines)


# ----------------------------------------------------------------------------- rendering


def render_findings(findings: list[Finding]) -> str:
    blockers = sum(1 for f in findings if f.severity == BLOCKER)
    warnings = len(findings) - blockers
    if not findings:
        return "no blockers or warnings"
    table = render_table(
        ["CODE", "WORKLOAD", "REASON"], [(f.code, f.subject, f.reason) for f in findings]
    )
    blocked = blocked_nodes(findings)
    footer = (
        f"{blockers} blocker{'s' * (blockers != 1)}, {warnings} warning{'s' * (warnings != 1)}; "
        "nodes held back by blockers: "
    ) + (", ".join(blocked) or "none")
    return f"{table}\n\n{footer}"


def render_plan(plan: Plan) -> str:
    rows = [
        (
            w.index,
            ", ".join(w.nodes),
            w.evictions,
            "-" if w.tightest_pdb is None else f"{w.tightest_pdb} ({w.remaining_budget} left)",
        )
        for w in plan.waves
    ]
    out = [render_table(["WAVE", "NODES", "EVICTED", "TIGHTEST PDB"], rows)]
    if plan.skipped:
        out.append("")
        out.append("skipped nodes:")
        for item in plan.skipped:
            detail = f" ({item.detail})" if item.detail else ""
            out.append(f"  {item.node}: {', '.join(item.reasons)}{detail}")
    proof = {
        True: "proved optimal",
        False: "search budget exhausted, not proved optimal",
        None: "no optimality claim",
    }
    out.append("")
    out.append(
        f"{_waves(len(plan.waves))}, algorithm {plan.algorithm} ({proof[plan.proved_optimal]}), "
        f"mode {plan.mode}, at most {plan.max_parallel} nodes per wave"
    )
    return "\n".join(out)


def _waves(count: int) -> str:
    return f"{count} wave" if count == 1 else f"{count} waves"


def render_simulation(result: SimResult, plan: Plan, start: dict[str, int], timeline: bool) -> str:
    held = (
        f"held after all {result.evictions} evictions"
        if not result.violations
        else f"broken {len(result.violations)} times"
    )
    lines = [
        f"plan             {_waves(len(plan.waves))} ({plan.algorithm}), "
        f"{result.waves_completed} completed",
        f"evictions        {result.evictions}",
        f"429 responses    {result.throttled}",
        f"PDB invariant    {held}",
        f"stalled          {'yes, wave ' + str(result.stalled_wave) if result.stalled else 'no'}",
        f"simulated time   {result.duration}s",
    ]
    if result.throttled_pdbs:
        lines.append("")
        lines.append("budgets that answered 429:")
        lines.extend(f"  {key}: {n}" for key, n in sorted(result.throttled_pdbs.items()))
    tightest = sorted(result.min_headroom.items(), key=lambda kv: (kv[1], kv[0]))
    lines.append("")
    lines.append(
        f"minimum headroom per PDB (currentHealthy - desiredHealthy), {len(tightest)} budgets:"
    )
    shown = tightest[:8]
    lines.append(render_table(["PDB", "AT START", "MINIMUM"], [(k, start[k], v) for k, v in shown]))
    if len(tightest) > len(shown):
        lines.append(f"... {len(tightest) - len(shown)} more budgets")
    if result.violations:
        lines.append("")
        lines.extend(result.violations[:5])
    if timeline:
        lines.append("")
        lines.append(
            render_table(
                ["TIME", "WAVE", "EVENT", "SUBJECT", "DETAIL"],
                [(e.time, e.wave, e.kind, e.subject, e.detail) for e in result.events],
            )
        )
    return "\n".join(lines)


# ----------------------------------------------------------------------------- commands


def _snapshot(args: argparse.Namespace) -> Snapshot:
    return load_snapshot(args.snapshot)


def _planner(args: argparse.Namespace, snapshot: Snapshot) -> Planner:
    return Planner(
        snapshot,
        mode=args.mode,
        surge_nodes=args.surge_nodes,
        max_parallel=args.max_parallel,
        allow_blocked=args.allow_blocked,
        algorithm=args.algorithm,
        search_budget=args.search_budget,
    )


def cmd_diagnose(args: argparse.Namespace) -> int:
    findings = diagnose(_snapshot(args))
    if args.format == "json":
        print(json.dumps([f.as_dict() for f in findings], indent=2, sort_keys=True))
    else:
        print(render_findings(findings))
    return 0


def cmd_plan(args: argparse.Namespace) -> int:
    plan = _planner(args, _snapshot(args)).plan()
    if args.format == "json":
        print(json.dumps(plan.to_dict(), indent=2, sort_keys=True))
    else:
        print(render_plan(plan))
    return 0


def _manual_plan(spec: str, mode: str) -> Plan:
    waves = [[n.strip() for n in part.split(",") if n.strip()] for part in spec.split(";")]
    return Plan.manual([w for w in waves if w], mode=mode)


def cmd_simulate(args: argparse.Namespace) -> int:
    snapshot = _snapshot(args)
    if args.waves:
        plan = _manual_plan(args.waves, args.mode)
    elif args.plan:
        plan = plan_from_dict(json.loads(Path(args.plan).read_text(encoding="utf-8")))
    else:
        plan = _planner(args, snapshot).plan()
    options = SimOptions(
        args.ready_delay, args.retry_interval, args.wave_timeout, args.upgrade_seconds
    )
    result = simulate(snapshot, plan, options)
    if args.format == "json":
        print(json.dumps(result.as_dict(), indent=2, sort_keys=True))
    else:
        statuses = pdb_math.evaluate_all(snapshot, ClusterState.from_snapshot(snapshot).all_pods())
        start = {k: s.headroom for k, s in statuses.items()}
        print(render_simulation(result, plan, start, args.timeline))
    return 0 if result.clean else 1


def cmd_synth(args: argparse.Namespace) -> int:
    text = synth.dumps(synth.generate(args.seed), args.format)
    if args.output:
        Path(args.output).write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    return 0


def cmd_bench(args: argparse.Namespace) -> int:
    report = run_bench(args.clusters, args.seed, args.max_parallel)
    print(format_report(report))
    return 0 if report.exact_matches_brute == len(report.rows) and report.all_clean else 1


# ----------------------------------------------------------------------------- parser


def _plan_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--mode",
        choices=MODES,
        default="reboot",
        help="reboot: drained nodes return empty; replace: same, plus --surge-nodes spare empty "
        "nodes that exist from the start",
    )
    parser.add_argument(
        "--surge-nodes",
        type=int,
        default=0,
        metavar="N",
        help="spare empty nodes added before wave 1 (needs --mode replace)",
    )
    parser.add_argument("--max-parallel", type=int, default=3, metavar="N")
    parser.add_argument("--allow-blocked", choices=("error", "skip"), default="error")
    parser.add_argument("--algorithm", choices=ALGORITHMS, default="auto")
    parser.add_argument(
        "--search-budget",
        type=int,
        default=5000,
        metavar="N",
        help="wave evaluations the exact search may spend before it stops",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="drainwave", description="Plan node-drain waves against PodDisruptionBudgets."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("diagnose", help="list drain blockers and warnings")
    p.add_argument("snapshot")
    p.add_argument("--format", choices=("table", "json"), default="table")
    p.set_defaults(func=cmd_diagnose)

    p = sub.add_parser("plan", help="plan drain waves")
    p.add_argument("snapshot")
    p.add_argument("--format", choices=("table", "json"), default="table")
    _plan_options(p)
    p.set_defaults(func=cmd_plan)

    p = sub.add_parser("simulate", help="replay a plan through a fake eviction API")
    p.add_argument("snapshot")
    p.add_argument("--format", choices=("table", "json"), default="table")
    p.add_argument("--plan", help="plan JSON from `drainwave plan --format json`")
    p.add_argument("--waves", help='manual waves, e.g. "node-a,node-b;node-c"')
    p.add_argument("--ready-delay", type=int, default=30, metavar="SECONDS")
    p.add_argument("--retry-interval", type=int, default=5, metavar="SECONDS")
    p.add_argument("--wave-timeout", type=int, default=600, metavar="SECONDS")
    p.add_argument("--upgrade-seconds", type=int, default=180, metavar="SECONDS")
    p.add_argument("--timeline", action="store_true", help="print every event")
    _plan_options(p)
    p.set_defaults(func=cmd_simulate)

    p = sub.add_parser("synth", help="write a seeded synthetic cluster snapshot")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--format", choices=("json", "yaml"), default="json")
    p.add_argument("--output", "-o")
    p.set_defaults(func=cmd_synth)

    p = sub.add_parser("bench", help="greedy vs branch-and-bound vs brute force")
    p.add_argument("--clusters", type=int, default=40)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--max-parallel", type=int, default=3, metavar="N")
    p.set_defaults(func=cmd_bench)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except PlanBlockedError as error:
        print(f"drainwave: {error}", file=sys.stderr)
        print(render_findings(error.findings), file=sys.stderr)
        return 2
    except PlanStuckError as error:
        print(f"drainwave: {error}", file=sys.stderr)
        for node in error.nodes:
            print(f"  {node}: {error.reasons[node]}", file=sys.stderr)
        return 2
    except (PlanError, SnapshotError, QuantityError, ValueError, OSError) as error:
        print(f"drainwave: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
