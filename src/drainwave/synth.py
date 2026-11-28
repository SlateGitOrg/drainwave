"""Seeded cluster generator with planted drain problems.

``generate`` builds the 18-node cluster described in the README; ``small_cluster`` builds the
4-5 node clusters used by the optimality benchmark. Both return a ``kubectl get -o json``
style ``List`` as a plain dict.
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import dataclass
from typing import Any

import yaml

ZONES = ("zone-a", "zone-b", "zone-c")
ZONE_KEY = "topology.kubernetes.io/zone"
HOSTNAME_KEY = "kubernetes.io/hostname"
SUFFIX_ALPHABET = "bcdfghjklmnpqrstvwxz2456789"

# Planted placements (node suffix = zone letter + index).
RATING_NODES = ("worker-a1", "worker-a1", "worker-a2")
REPORT_CACHE_NODES = ("worker-a2", "worker-a2")
SEARCH_NODES = ("worker-a1", "worker-a2", "worker-a2")
DEBUG_SHELL_NODE = "worker-c1"
GPU_NODE = "worker-c2"
ETCD_NODES = ("worker-b1", "worker-b2", "worker-a3", "worker-c3", "worker-c4")
CRON_NODE = "worker-a5"
ZONE_B_TRIO = ("worker-b1", "worker-b2", "worker-b3")
BATCH_NODES = ("worker-a6", "worker-b6", "worker-c6")


@dataclass(frozen=True)
class Spec:
    name: str
    namespace: str
    replicas: int
    cpu: int
    pdb: str | None  # "u1", "p50", "m1", "u25" or None


def pdb_allowed(replicas: int, style: str | None) -> int:
    """Disruptions a freshly generated budget allows with every replica healthy."""
    if style is None:
        return replicas
    if style in ("u1", "m1"):
        return 1
    if style == "p50":
        return replicas - math.ceil(replicas * 50 / 100)
    if style == "u25":
        return math.ceil(replicas * 25 / 100)
    raise ValueError(style)


def _pdb_spec(replicas: int, style: str) -> dict[str, Any]:
    if style == "u1":
        return {"maxUnavailable": 1}
    if style == "u25":
        return {"maxUnavailable": "25%"}
    if style == "p50":
        return {"minAvailable": "50%"}
    return {"minAvailable": replicas - 1}


# Stateless services that fit any ordinary node: (name, namespace, replicas, millicores, pdb).
GENERAL = (
    Spec("charging-gateway", "billing", 10, 250, "u25"),
    Spec("usage-collector", "billing", 12, 200, "u25"),
    Spec("cdr-normalizer", "billing", 8, 250, "u25"),
    Spec("invoice-renderer", "billing", 6, 300, "p50"),
    Spec("sms-router", "messaging", 12, 200, "u25"),
    Spec("smsc-gateway", "messaging", 8, 250, "u25"),
    Spec("mms-relay", "messaging", 6, 250, "p50"),
    Spec("ussd-menu", "messaging", 8, 150, "u25"),
    Spec("provisioning-api", "provisioning", 8, 300, "u25"),
    Spec("sim-activation", "provisioning", 6, 250, "m1"),
    Spec("number-portability", "provisioning", 6, 250, "p50"),
    Spec("customer-portal-api", "portal", 10, 250, "u25"),
    Spec("portal-web", "portal", 8, 150, "u25"),
    Spec("auth-gateway", "portal", 8, 200, "u25"),
    Spec("notification-dispatch", "platform", 8, 200, "u25"),
    Spec("fraud-scoring", "platform", 6, 300, "p50"),
    Spec("policy-control", "platform", 6, 300, "u1"),
    Spec("otp-service", "platform", 5, 150, "u1"),
)

# Data-residency services: pinned to zone-b, spread over the near-full trio.
RESIDENCY = (
    "subscriber-profile",
    "roaming-hub",
    "quota-service",
    "usage-ledger",
    "consent-store",
    "number-registry",
    "lawful-intercept-proxy",
    "kyc-checker",
    "dispute-service",
    "tax-calculator",
    "rates-sync",
    "plan-catalog",
    "order-manager",
    "audit-log",
)

BATCH = (
    Spec("batch-invoice-run", "billing", 4, 400, None),
    Spec("batch-cdr-rollup", "billing", 5, 400, None),
    Spec("batch-churn-score", "analytics", 3, 500, None),
    Spec("batch-reconcile", "billing", 4, 400, None),
)

STATEFUL = (
    Spec("ledger-db", "core-data", 3, 400, "u1"),
    Spec("kafka-bus", "core-data", 3, 400, "u1"),
)


class _Namer:
    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.used: set[str] = set()

    def suffix(self, prefix: str, size: int = 5) -> str:
        while True:
            name = f"{prefix}-{''.join(self.rng.choices(SUFFIX_ALPHABET, k=size))}"
            if name not in self.used:
                self.used.add(name)
                return name


def _meta(
    name: str,
    namespace: str | None = None,
    labels: dict[str, str] | None = None,
    owner: dict[str, str] | None = None,
) -> dict[str, Any]:
    meta: dict[str, Any] = {"name": name}
    if namespace:
        meta["namespace"] = namespace
    if labels:
        meta["labels"] = labels
    if owner:
        meta["ownerReferences"] = [{**owner, "controller": True}]
    return meta


def _node(name: str, zone: str, *, cpu: str, memory: str, batch: bool = False) -> dict[str, Any]:
    labels = {HOSTNAME_KEY: name, ZONE_KEY: zone}
    spec: dict[str, Any] = {}
    if batch:
        labels["workload-class"] = "batch"
        spec["taints"] = [{"key": "dedicated", "value": "batch", "effect": "NoSchedule"}]
    return {
        "kind": "Node",
        "metadata": _meta(name, labels=labels),
        "spec": spec,
        "status": {"allocatable": {"cpu": cpu, "memory": memory, "pods": "110"}},
    }


def _pod(
    namespace: str,
    name: str,
    node: str,
    cpu: int,
    *,
    labels: dict[str, str],
    owner: dict[str, str] | None,
    spec_extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "nodeName": node,
        "containers": [
            {
                "name": "main",
                "resources": {"requests": {"cpu": f"{cpu}m", "memory": f"{cpu * 4}Mi"}},
            }
        ],
    }
    spec.update(spec_extra or {})
    return {
        "kind": "Pod",
        "metadata": _meta(name, namespace, labels, owner),
        "spec": spec,
        "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]},
    }


def _hostname_anti_affinity(app: str) -> dict[str, Any]:
    return {
        "podAntiAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": [
                {
                    "labelSelector": {"matchLabels": {"app": app}},
                    "topologyKey": HOSTNAME_KEY,
                }
            ]
        }
    }


def _pdb(
    namespace: str, name: str, selector: dict[str, Any], spec: dict[str, Any]
) -> dict[str, Any]:
    return {
        "kind": "PodDisruptionBudget",
        "metadata": _meta(name, namespace),
        "spec": {"selector": selector, **spec},
    }


class _Builder:
    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.namer = _Namer(self.rng)
        self.items: list[dict[str, Any]] = []
        self.used_cpu: dict[str, int] = {}
        self.used_pods: dict[tuple[str, str], int] = {}

    def add_node(self, obj: dict[str, Any]) -> None:
        self.items.append(obj)
        self.used_cpu[obj["metadata"]["name"]] = 0

    def workload(
        self,
        kind: str,
        namespace: str,
        name: str,
        replicas: int,
        pdb: str | None,
        *,
        pod_labels: dict[str, str] | None = None,
    ) -> dict[str, str]:
        """Add the controller (and ReplicaSet for Deployments); return the pod owner ref."""
        labels = {"app": name, **(pod_labels or {})}
        spec = {"replicas": replicas, "selector": {"matchLabels": {"app": name}}}
        self.items.append(
            {"kind": kind, "metadata": _meta(name, namespace, {"app": name}), "spec": spec}
        )
        owner = {"kind": kind, "name": name}
        if kind == "Deployment":
            rs_name = self.namer.suffix(name, 9)
            rs_spec = {"replicas": replicas, "selector": {"matchLabels": labels}}
            self.items.append(
                {
                    "kind": "ReplicaSet",
                    "metadata": _meta(
                        rs_name, namespace, labels, {"kind": "Deployment", "name": name}
                    ),
                    "spec": rs_spec,
                }
            )
            owner = {"kind": "ReplicaSet", "name": rs_name}
        if pdb is not None:
            self.items.append(
                _pdb(namespace, name, {"matchLabels": {"app": name}}, _pdb_spec(replicas, pdb))
            )
        return owner

    def pod(self, namespace: str, name: str, node: str, cpu: int, **kwargs: Any) -> None:
        self.used_cpu[node] += cpu
        self.items.append(_pod(namespace, name, node, cpu, **kwargs))

    def place_spec(
        self,
        spec: Spec,
        *,
        eligible: list[str],
        cap: dict[str, int],
        anti_affinity: bool = False,
        kind: str = "Deployment",
        spec_extra: dict[str, Any] | None = None,
        cpu_scale: float = 1.0,
    ) -> None:
        owner = self.workload(kind, spec.namespace, spec.name, spec.replicas, spec.pdb)
        per_node = pdb_allowed(spec.replicas, spec.pdb)
        cpu = int(spec.cpu * cpu_scale)
        extra = dict(spec_extra or {})
        if anti_affinity:
            extra["affinity"] = _hostname_anti_affinity(spec.name)
            per_node = 1
        for index in range(spec.replicas):
            options = [
                n
                for n in eligible
                if self.used_cpu[n] + cpu <= cap[n]
                and self.used_pods.get((n, spec.name), 0) < per_node
            ]
            if not options:
                raise RuntimeError(f"generator found no room for {spec.name}")
            node = min(
                options, key=lambda n: (self.used_pods.get((n, spec.name), 0), self.rng.random())
            )
            self.used_pods[(node, spec.name)] = self.used_pods.get((node, spec.name), 0) + 1
            pod_name = (
                f"{spec.name}-{index}"
                if kind == "StatefulSet"
                else self.namer.suffix(owner["name"])
            )
            self.pod(
                spec.namespace,
                pod_name,
                node,
                cpu,
                labels={"app": spec.name},
                owner={"kind": kind, "name": spec.name} if kind == "StatefulSet" else owner,
                spec_extra=extra,
            )


def generate(seed: int) -> dict[str, Any]:
    """The 18-node cluster: 3 zones, 3 batch-tainted nodes, ~45 workloads, ~240 pods."""
    b = _Builder(seed)
    rng = b.rng
    names: dict[str, str] = {}
    for zone_index, letter in enumerate("abc"):
        for i in range(1, 7):
            name = f"worker-{letter}{i}"
            names[name] = ZONES[zone_index]
            b.add_node(
                _node(name, ZONES[zone_index], cpu="8", memory="32Gi", batch=name in BATCH_NODES)
            )
    cap = {n: 5000 for n in names}
    cap.update({"worker-b4": 3900, "worker-b5": 3900, **dict.fromkeys(BATCH_NODES, 5000)})
    general = [n for n in names if n not in BATCH_NODES and n not in ZONE_B_TRIO]

    # Planted: zero budget, unmanaged pod, local storage, overlapping budgets, unplaceable pod.
    rating = b.workload("Deployment", "billing", "rating-engine", 3, None)
    b.items.append(
        _pdb(
            "billing",
            "rating-engine",
            {"matchLabels": {"app": "rating-engine"}},
            {"minAvailable": 3},
        )
    )
    for node in RATING_NODES:
        b.pod(
            "billing",
            b.namer.suffix(rating["name"]),
            node,
            400,
            labels={"app": "rating-engine"},
            owner=rating,
        )
    b.pod("ops", "debug-shell", DEBUG_SHELL_NODE, 100, labels={"run": "debug-shell"}, owner=None)
    report = b.workload("Deployment", "analytics", "report-cache", 2, "u1")
    for node in REPORT_CACHE_NODES:
        b.pod(
            "analytics",
            b.namer.suffix(report["name"]),
            node,
            300,
            labels={"app": "report-cache"},
            owner=report,
            spec_extra={"volumes": [{"name": "scratch", "emptyDir": {}}]},
        )
    search = b.workload("Deployment", "search", "search", 3, "u1", pod_labels={"tier": "search"})
    b.items.append(
        _pdb("search", "search-tier", {"matchLabels": {"tier": "search"}}, {"minAvailable": "50%"})
    )
    for node in SEARCH_NODES:
        b.pod(
            "search",
            b.namer.suffix(search["name"]),
            node,
            350,
            labels={"app": "search", "tier": "search"},
            owner=search,
        )
    gpu = b.workload("Deployment", "analytics", "gpu-inference", 2, "u1")
    pinned = {
        "nodeAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [
                    {
                        "matchExpressions": [
                            {"key": HOSTNAME_KEY, "operator": "In", "values": [GPU_NODE]}
                        ]
                    }
                ]
            }
        }
    }
    for _ in range(2):
        b.pod(
            "analytics",
            b.namer.suffix(gpu["name"]),
            GPU_NODE,
            500,
            labels={"app": "gpu-inference"},
            owner=gpu,
            spec_extra={"affinity": pinned},
        )
    cron = b.workload("Deployment", "ops", "cron-runner", 1, None)
    b.pod(
        "ops",
        b.namer.suffix(cron["name"]),
        CRON_NODE,
        100,
        labels={"app": "cron-runner"},
        owner=cron,
    )

    # etcd-events: five replicas on five nodes, two inside the near-full zone-b trio.
    b.workload("StatefulSet", "platform", "etcd-events", 5, "u1")
    for index, node in enumerate(ETCD_NODES):
        b.pod(
            "platform",
            f"etcd-events-{index}",
            node,
            300,
            labels={"app": "etcd-events"},
            owner={"kind": "StatefulSet", "name": "etcd-events"},
            spec_extra={"affinity": _hostname_anti_affinity("etcd-events")},
        )

    # Data-residency services: required zone-b selector, one replica on each trio node.
    zone_b = {"nodeSelector": {ZONE_KEY: "zone-b"}}
    for name in RESIDENCY:
        cpu = rng.choice((450, 500))
        owner = b.workload("Deployment", "residency", name, 3, "u1")
        extra = {**zone_b, "affinity": _hostname_anti_affinity(name)}
        for node in rng.sample(ZONE_B_TRIO, 3):
            b.pod(
                "residency",
                b.namer.suffix(owner["name"]),
                node,
                cpu,
                labels={"app": name},
                owner=owner,
                spec_extra=extra,
            )

    # Batch workloads on the tainted nodes.
    batch_extra = {
        "nodeSelector": {"workload-class": "batch"},
        "tolerations": [
            {"key": "dedicated", "operator": "Equal", "value": "batch", "effect": "NoSchedule"}
        ],
    }
    for spec in BATCH:
        b.place_spec(
            spec,
            eligible=list(BATCH_NODES),
            cap=cap,
            spec_extra=batch_extra,
            cpu_scale=rng.choice((0.9, 1.0)),
        )

    for spec in STATEFUL:
        b.place_spec(spec, eligible=general, cap=cap, anti_affinity=True, kind="StatefulSet")
    order = list(GENERAL)
    rng.shuffle(order)
    for spec in order:
        b.place_spec(spec, eligible=general, cap=cap, cpu_scale=rng.choice((0.9, 1.0, 1.1)))

    # DaemonSets: one pod per node; drain ignores them.
    for ds_name, cpu in (("node-exporter", 50), ("log-agent", 100)):
        b.workload("DaemonSet", "kube-system", ds_name, 0, None)
        b.items[-1]["spec"] = {"selector": {"matchLabels": {"app": ds_name}}}
        for node in names:
            b.pod(
                "kube-system",
                b.namer.suffix(ds_name),
                node,
                cpu,
                labels={"app": ds_name},
                owner={"kind": "DaemonSet", "name": ds_name},
                spec_extra={"tolerations": [{"operator": "Exists"}]},
            )
    return _list(b.items)


_KIND_ORDER = {
    "Node": 0,
    "DaemonSet": 1,
    "Deployment": 2,
    "StatefulSet": 3,
    "ReplicaSet": 4,
    "PodDisruptionBudget": 5,
    "Pod": 6,
}


def _list(items: list[dict[str, Any]]) -> dict[str, Any]:
    ordered = sorted(
        items,
        key=lambda i: (
            _KIND_ORDER[i["kind"]],
            i["metadata"].get("namespace", ""),
            i["metadata"]["name"],
        ),
    )
    return {"apiVersion": "v1", "kind": "List", "items": ordered}


def small_cluster(seed: int, attempt: int = 0) -> dict[str, Any]:
    """A 4-5 node cluster with tight capacity, for the optimality benchmark."""
    rng = random.Random(seed * 1009 + attempt)
    b = _Builder(seed * 1009 + attempt)
    node_count = 4 + (seed % 2)
    names = []
    for i in range(node_count):
        name = f"n{i + 1}"
        names.append(name)
        b.add_node(_node(name, ZONES[i % 2], cpu="4", memory="16Gi"))
    cap = dict.fromkeys(names, 2400)
    styles = ("u1", "p50", "m1", "u25")
    for index in range(rng.randint(3, 5)):
        replicas = rng.choice((2, 2, 3))
        spec = Spec(
            f"svc-{index + 1}",
            "app",
            replicas,
            rng.choice((300, 400, 500, 600)),
            rng.choice(styles),
        )
        spec_anti = rng.random() < 0.3
        kept = (len(b.items), dict(b.used_cpu), dict(b.used_pods))
        try:
            b.place_spec(spec, eligible=names, cap=cap, anti_affinity=spec_anti)
        except RuntimeError:
            del b.items[kept[0] :]
            b.used_cpu, b.used_pods = kept[1], kept[2]
            break
    return _list(b.items)


def dumps(document: dict[str, Any], fmt: str = "json") -> str:
    if fmt == "yaml":
        return yaml.safe_dump(document, sort_keys=False)
    return json.dumps(document, indent=1) + "\n"
