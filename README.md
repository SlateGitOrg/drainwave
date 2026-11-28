# drainwave

[![CI](https://github.com/SlateGitOrg/drainwave/actions/workflows/ci.yml/badge.svg)](https://github.com/SlateGitOrg/drainwave/actions/workflows/ci.yml)

![drainwave](assets/hero.png)

drainwave plans the order in which to drain Kubernetes nodes for an OS patch or a minor-version upgrade. It reads a `kubectl get -o json` snapshot, evaluates every PodDisruptionBudget the way the disruption controller does, groups nodes into waves, and replays every planned eviction against a fake eviction API that answers 429 when a budget would be breached. A plan is only reported with a verified timeline, so a wave does not stall on a 429 and no evicted pod is left without a node that fits it.

## The problem

Clusters that run rating, messaging and provisioning services need every node drained for each monthly OS image and each quarterly Kubernetes upgrade. `kubectl drain` waits indefinitely on a PodDisruptionBudget that allows zero disruptions. A bad drain order leaves evicted pods with no node that fits them. Draining two nodes that each hold a replica of the same quorum StatefulSet in one batch takes it below quorum. Teams usually find this out inside the maintenance window and fall back to force-deleting pods.

drainwave moves that discovery before the window: `diagnose` lists what blocks a drain, `plan` orders the nodes into waves that respect every budget and every replacement placement, and `simulate` proves the plan against the eviction semantics.

## How it works

```mermaid
flowchart LR
    A["Cluster snapshot<br/>kubectl JSON or YAML"] --> B["model<br/>nodes, pods, owners,<br/>exact quantities"]
    B --> C["diagnose<br/>blockers and warnings"]
    B --> D["planner<br/>greedy or branch-and-bound"]
    C -->|"blocked nodes"| D
    P["pdb<br/>disruptionsAllowed"] --> D
    F["fit<br/>scheduler filter and score"] --> D
    D --> W["wave plan"]
    W --> S["simulate<br/>fake eviction API"]
    P --> S
    S --> T["verified timeline<br/>429 count, PDB headroom"]
```

- `model` loads Nodes, Pods, PodDisruptionBudgets, Deployments, ReplicaSets, StatefulSets and DaemonSets, resolves each pod's controller through ownerReferences, and parses quantities with exact fractions into integer millicores and bytes.
- `pdb` computes `desiredHealthy`, `currentHealthy` and `disruptionsAllowed` from the selector, the controllers' replica counts (for `maxUnavailable` and percentages) or the matched pod count (for an integer `minAvailable`). Percentages round up.
- `fit` is a compact scheduler: CPU, memory and pod-count fit, cordons, nodeSelector, required node affinity (`matchExpressions`, and `matchFields` on `metadata.name`; other fields are rejected), taints and tolerations, required pod anti-affinity on hostname and zone (a term without `labelSelector` selects nothing, `namespaceSelector` is rejected), and a least-allocated score with a node-name tie-break. DaemonSet and mirror pods are ignored: they do not count toward capacity or the pod-count limit, and their budgets are not evaluated. Pod requests are the sum of the regular containers; initContainers and pod overhead are not counted.
- `diagnose` reports `ZERO_BUDGET`, `UNMANAGED_POD`, `LOCAL_STORAGE`, `OVERLAPPING_PDB` and `NO_FEASIBLE_NODE` as blockers and `SINGLE_REPLICA_NO_PDB` as a warning.
- `planner` builds waves of at most `--max-parallel` nodes. In a wave, the evictions charged to each budget may not exceed its `disruptionsAllowed` at wave start, and every replacement must fit on nodes outside the wave. A drained node is reopened empty after its wave in both modes; `--mode replace --surge-nodes N` differs from `--mode reboot` only in that N spare empty nodes exist from the start and absorb evicted pods. It runs a greedy pass, then an exact branch-and-bound for clusters of 12 nodes or fewer.
- `simulate` replays the plan, retries on 429, makes replacements Ready after a delay, and checks `currentHealthy >= desiredHealthy` for every budget after every eviction.

## Quick start

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
. .venv/bin/activate

drainwave synth --seed 7 -o cluster.json   # 18 nodes, 3 zones, 258 pods (synthetic)
drainwave diagnose cluster.json
drainwave plan cluster.json --allow-blocked skip
drainwave plan cluster.json --allow-blocked skip --format json > plan.json
drainwave simulate cluster.json --plan plan.json
drainwave simulate cluster.json --waves "worker-b1,worker-b2,worker-b3"   # a naive wave
drainwave bench --clusters 40
bash scripts/demo.sh                       # all of the above, from seed 7
```

A real cluster works the same way: `kubectl get nodes,pods,pdb,deploy,rs,sts,ds -A -o json > cluster.json`. `simulate` exits 1 if any 429, invariant violation or stalled wave occurs. `plan` exits 2 and lists the findings if blockers exist and `--allow-blocked skip` was not given.

## Example output

The snapshot comes from `drainwave synth --seed 7`; it is synthetic. Planted in it: `rating-engine` (3 replicas, PDB `minAvailable: 3`), a bare pod `debug-shell`, `report-cache` with an `emptyDir`, `search` pods selected by two budgets, `gpu-inference` pinned to one node, a single-replica `cron-runner`, and an `etcd-events` StatefulSet on five nodes, two of them in a near-full zone-b trio.

Output of `bash scripts/demo.sh` (long lists elided with `...`):

```text
== diagnose ==
CODE                   WORKLOAD                 REASON
---------------------  -----------------------  -----------------------------------------------------------------------------
ZERO_BUDGET            billing/rating-engine    billing/rating-engine allows 0 disruptions (3 healthy, 3 desired)
UNMANAGED_POD          ops/debug-shell          no controller will recreate it
LOCAL_STORAGE          analytics/report-cache   emptyDir data is lost on eviction
OVERLAPPING_PDB        search/search            selected by 2 budgets: search/search, search/search-tier
NO_FEASIBLE_NODE       analytics/gpu-inference  no other node fits it when worker-c2 drains (node-affinity on 14, taint on 3)
SINGLE_REPLICA_NO_PDB  ops/cron-runner          one replica and no budget: drain means downtime

5 blockers, 1 warning; nodes held back by blockers: worker-a1, worker-a2, worker-c1, worker-c2

== plan (blocked nodes skipped) ==
WAVE  NODES                            EVICTED  TIGHTEST PDB
----  -------------------------------  -------  --------------------------------
1     worker-a5, worker-b1, worker-c5  42       billing/cdr-normalizer (0 left)
2     worker-a4, worker-a6, worker-b2  40       platform/etcd-events (0 left)
3     worker-b3, worker-b6, worker-c4  38       core-data/kafka-bus (0 left)
4     worker-b4, worker-c6             27       platform/policy-control (0 left)
5     worker-b5, worker-c3             37       billing/usage-collector (0 left)
6     worker-a3                        18       billing/cdr-normalizer (0 left)

skipped nodes:
  worker-a1: OVERLAPPING_PDB, ZERO_BUDGET
  worker-a2: LOCAL_STORAGE, OVERLAPPING_PDB, ZERO_BUDGET
  worker-c1: UNMANAGED_POD
  worker-c2: NO_FEASIBLE_NODE

6 waves, algorithm greedy (no optimality claim), mode reboot, at most 3 nodes per wave

== simulate ==
plan             6 waves (greedy), 6 completed
evictions        202
429 responses    0
PDB invariant    held after all 202 evictions
stalled          no
simulated time   1260s

minimum headroom per PDB (currentHealthy - desiredHealthy), 40 budgets:
PDB                      AT START  MINIMUM
-----------------------  --------  -------
billing/cdr-normalizer   2         0
billing/rating-engine    0         0
billing/usage-collector  3         0
core-data/kafka-bus      1         0
core-data/ledger-db      1         0
messaging/mms-relay      3         0
messaging/smsc-gateway   2         0
messaging/ussd-menu      2         0
... 32 more budgets

== the naive wave: drain the zone-b trio together ==
plan             1 wave (manual), 0 completed
evictions        38
429 responses    912
PDB invariant    held after all 38 evictions
stalled          yes, wave 1
simulated time   600s

budgets that answered 429:
  platform/etcd-events: 6
  residency/audit-log: 18
  ...

...

== bench: greedy vs branch-and-bound vs brute force ==
clusters                       40 (4-5 nodes, 6-13 pods each)
max nodes per wave             3
branch-and-bound == brute      40/40
greedy == optimal              34/40
greedy extra waves             6 total, worst 1
plans replayed with 0 x 429    80/80

optimal waves  clusters  greedy optimal  greedy +1  greedy +2 or more
            3        11               8          3                   0
            4        27              24          3                   0
            5         2               2          0                   0
```

`429 responses` counts every refused eviction attempt, including the retry every 5 s until the 600 s wave timeout, so 912 is not the number of distinct pods or budgets refused; the per-budget lines below it show where the refusals came from.

The naive wave drains `worker-b1`, `worker-b2` and `worker-b3` together. The eviction API answers 429 for `platform/etcd-events` and for the zone-b data-residency budgets, and the wave never completes. The planner puts `worker-b1` and `worker-b2` in different waves and never drains the trio together. On 40 seeded 4-5 node clusters (seeds counted up from 1; a seed is skipped when its cluster has a blocker or no feasible plan, so the figures describe drainable clusters only), branch-and-bound matched brute-force enumeration on all 40; the greedy planner was optimal on 34 and one wave over on the other 6.

## Design decisions

- **Correctness is defined by the eviction API, not the planner.** Every plan is replayed through a fake endpoint that keeps its own `disruptionsAllowed` counter per budget and answers 429 when it is spent, then re-derives the PDB status from pod health after every eviction. A planner bug shows up as a 429 or a violation rather than a confident wrong plan. The cost is a simulator that duplicates some of the planner's bookkeeping.
- **Waves charge budgets at wave start.** All evictions in a wave count against `disruptionsAllowed` as computed before the wave, which is the safe reading when pods are evicted concurrently. It rejects some waves that a strictly serial drain with fast replacements would survive.
- **Replacements must fit outside the wave.** A wave is accepted only if every evicted pod's replacement can be scheduled on a node that is not draining in the same wave, using the same filter the simulator uses. This is stricter than waiting for capacity to appear, and it is what prevents pods stranded with no node.
- **Greedy first, exact only when small.** Most-constrained-node-first is fast and scales to large clusters, but the plan states "no optimality claim". Branch-and-bound runs for 12 nodes or fewer under a search budget (`--search-budget`) and only reports "proved optimal" when it finished. The benchmark measures the greedy gap instead of asserting one.
- **Budgets charge every pod.** Planner and simulator count every evicted pod against its budget. The real eviction API lets an already-unready pod through a zero budget (`IfHealthyBudget`), so plans are conservative for clusters that start with unhealthy pods.
- **A compact scheduler, not the real one.** `fit` implements the filters that decide drain feasibility (resources, taints, required affinity and anti-affinity on hostname and zone) and ignores preferred rules, topology spread and volumes. Snapshots that depend on those can be over-optimistic. Pod requests ignore initContainers and pod overhead, and DaemonSet pods use no capacity, so tight nodes can be slightly over-committed in the plan.
- **Blocked nodes are skipped, not guessed at.** With `--allow-blocked skip` nodes that hold a blocker are listed and left out of the plan. Without it the planner refuses, since an unattended drain of a zero-budget node would hang.

## Testing

```bash
GITHUB_ACTIONS=true CI=true COLUMNS=80 .venv/bin/python -m pytest -q
```

179 tests pass. They cover PDB arithmetic (including percentage rounding and the matched-pod-count rule), exact quantity parsing, the scheduler filter against hand-written fixtures, the five planted blockers and the warning on seed 7, the wave constraints, plan replay for seed 7 and 50 other seeds with zero 429s and the invariant holding after every eviction, the naive zone-b wave failing on the `etcd-events` budget, branch-and-bound against brute-force enumeration (the 40-cluster comparison above is a test), byte-identical plan JSON from two interpreters with different `PYTHONHASHSEED` values, `matchFields` on `metadata.name`, nil versus empty anti-affinity selectors, and the CLI. The suite takes about 80 seconds, most of it simulating the 51 seeded clusters.

## Project layout

```text
src/drainwave/
  model.py      snapshot loading, owner resolution, exact quantities
  pdb.py        PodDisruptionBudget evaluation
  fit.py        scheduler filter, scoring and cluster state
  diagnose.py   blockers and warnings with reason codes
  planner.py    greedy, branch-and-bound and brute-force wave planning
  simulate.py   fake eviction API and timeline replay
  synth.py      seeded cluster generator with planted cases
  bench.py      greedy vs optimal benchmark
  cli.py        diagnose, plan, simulate, synth, bench
scripts/demo.sh end-to-end run on seed 7
tests/          unit, fixture, property and CLI tests
```

## License

MIT. See `LICENSE`.
