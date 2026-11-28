from __future__ import annotations

import json

from drainwave import synth
from drainwave.bench import run_bench
from drainwave.cli import main
from drainwave.model import load_snapshot, snapshot_from_object
from drainwave.planner import Plan, Planner
from drainwave.simulate import SimOptions, simulate
from helpers import clean, cluster, node, pdb, spread, web


def test_simulation_records_a_timeline_and_headroom() -> None:
    items = [node(f"n{i}") for i in range(1, 5)]
    items += web("api", ["n1", "n2", "n3"], spec=spread("api"))
    items.append(pdb("api", "api", max_unavailable=1))
    snapshot = cluster(items)
    plan = Planner(snapshot).plan()
    result = simulate(snapshot, plan, SimOptions(ready_delay=30))
    assert result.evictions == sum(w.evictions for w in plan.waves) >= 3
    assert result.throttled == 0
    assert result.min_headroom["app/api"] == 0
    kinds = {e.kind for e in result.events}
    assert "evict" in kinds
    assert [e.time for e in result.events] == sorted(e.time for e in result.events)


def test_two_nodes_of_a_one_disruption_budget_get_a_429() -> None:
    items = [node("n1"), node("n2"), node("n3"), *web("api", ["n1", "n2", "n3"])]
    items.append(pdb("api", "api", max_unavailable=1))
    result = simulate(cluster(items), Plan.manual([["n1", "n2"]]), SimOptions(wave_timeout=60))
    assert result.throttled > 0
    assert set(result.throttled_pdbs) == {"app/api"}
    assert result.violations == []


def test_invariant_holds_after_every_eviction_on_seed7() -> None:
    snapshot = snapshot_from_object(synth.generate(7))
    plan = Planner(snapshot, allow_blocked="skip").plan()
    result = simulate(snapshot, plan)
    assert result.evictions == sum(w.evictions for w in plan.waves)
    assert result.violations == []
    assert all(v >= 0 for v in result.min_headroom.values())


def test_bench_reports_a_measured_gap() -> None:
    report = run_bench(6, 1, 3)
    assert len(report.rows) == 6
    assert report.exact_matches_brute == 6
    assert report.all_clean
    assert all(r.greedy >= r.brute for r in report.rows)
    assert all(4 <= r.nodes <= 5 for r in report.rows)


def test_bench_acceptance_forty_seeded_clusters() -> None:
    report = run_bench(40, 1, 3)
    assert len(report.rows) == 40
    assert report.exact_matches_brute == 40
    assert all(r.exact == r.brute for r in report.rows)
    assert all(r.greedy >= r.brute for r in report.rows)
    assert report.all_clean


def test_small_clusters_are_deterministic() -> None:
    assert synth.small_cluster(3, 0) == synth.small_cluster(3, 0)
    assert synth.small_cluster(3, 0) != synth.small_cluster(4, 0)


def test_seed7_shape_and_planted_workloads(seed7) -> None:
    snapshot = seed7
    assert len(snapshot.nodes) == 18
    assert {n.zone for n in snapshot.nodes.values()} == set(synth.ZONES)
    tainted = [n for n in snapshot.nodes.values() if n.taints]
    assert len(tainted) == 3
    assert all(t.key == "dedicated" and t.value == "batch" for n in tainted for t in n.taints)
    assert all(n.cpu == 8000 and n.memory == 32 * 2**30 for n in snapshot.nodes.values())
    workloads: dict[str, int] = {}
    for p in snapshot.pods:
        owner = snapshot.workload_of(p)
        if owner is not None:
            workloads[owner.key] = workloads.get(owner.key, 0) + 1
    assert workloads["billing/rating-engine"] == 3
    assert workloads["platform/etcd-events"] == 5
    assert {"analytics/report-cache", "analytics/gpu-inference", "search/search"} <= set(workloads)
    assert workloads["ops/cron-runner"] == 1
    assert any(p.key == "ops/debug-shell" and p.owner is None for p in snapshot.pods)
    assert any(p.empty_dir for p in snapshot.pods if p.name.startswith("report-cache"))
    assert 200 <= len(snapshot.pods) <= 300
    assert synth.generate(7) == synth.generate(7)
    assert synth.generate(7) != synth.generate(8)


def test_cli_synth_writes_json_and_yaml(tmp_path, capsys) -> None:
    out = tmp_path / "c.yaml"
    assert main(["synth", "--seed", "7", "--format", "yaml", "-o", str(out)]) == 0
    assert len(load_snapshot(out).nodes) == 18
    assert main(["synth", "--seed", "7"]) == 0
    assert json.loads(capsys.readouterr().out)["kind"] == "List"


def test_cli_diagnose_table(seed7_file, capsys) -> None:
    assert main(["diagnose", str(seed7_file)]) == 0
    out = clean(capsys.readouterr().out)
    assert "ZERO_BUDGET billing/rating-engine" in out
    assert "5 blockers, 1 warning" in out


def test_cli_diagnose_json(seed7_file, capsys) -> None:
    assert main(["diagnose", str(seed7_file), "--format", "json"]) == 0
    codes = [f["code"] for f in json.loads(capsys.readouterr().out)]
    assert codes.count("SINGLE_REPLICA_NO_PDB") == 1
    assert len(codes) == 6


def test_cli_plan_refuses_blocked_clusters(seed7_file, capsys) -> None:
    assert main(["plan", str(seed7_file)]) == 2
    err = clean(capsys.readouterr().err)
    assert "5 blockers stop a drain" in err


def test_cli_plan_table_and_json(seed7_file, capsys) -> None:
    assert main(["plan", str(seed7_file), "--allow-blocked", "skip"]) == 0
    out = clean(capsys.readouterr().out)
    assert "WAVE NODES EVICTED TIGHTEST PDB" in out
    assert "skipped nodes:" in out
    assert main(["plan", str(seed7_file), "--allow-blocked", "skip", "--format", "json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["algorithm"] == "greedy"
    assert data["waves"][0]["wave"] == 1


def test_cli_simulate_plan_file_and_manual_waves(seed7_file, tmp_path, capsys) -> None:
    assert main(["plan", str(seed7_file), "--allow-blocked", "skip", "--format", "json"]) == 0
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(capsys.readouterr().out, encoding="utf-8")
    assert main(["simulate", str(seed7_file), "--plan", str(plan_file)]) == 0
    assert "429 responses 0" in clean(capsys.readouterr().out)
    code = main(["simulate", str(seed7_file), "--waves", "worker-b1,worker-b2,worker-b3"])
    out = clean(capsys.readouterr().out)
    assert code == 1
    assert "platform/etcd-events" in out
    assert "stalled yes, wave 1" in out


def test_cli_reports_a_missing_file(tmp_path, capsys) -> None:
    assert main(["diagnose", str(tmp_path / "missing.json")]) == 2
    assert "drainwave:" in capsys.readouterr().err


def test_cli_bench(capsys) -> None:
    assert main(["bench", "--clusters", "5"]) == 0
    out = clean(capsys.readouterr().out)
    assert "branch-and-bound == brute 5/5" in out


def test_a_single_wave_is_not_pluralised(seed7_file, capsys) -> None:
    code = main(["simulate", str(seed7_file), "--waves", "worker-b1,worker-b2,worker-b3"])
    assert code == 1
    assert "plan 1 wave (manual), 0 completed" in clean(capsys.readouterr().out)
