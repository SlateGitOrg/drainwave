"""Small builders for kubectl-style objects used across the tests."""

from __future__ import annotations

import re
from typing import Any

from drainwave.model import Snapshot, snapshot_from_object

ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
HOSTNAME = "kubernetes.io/hostname"
ZONE = "topology.kubernetes.io/zone"


def clean(text: str) -> str:
    """Strip ANSI codes and collapse whitespace before asserting on CLI output."""
    return re.sub(r"\s+", " ", ANSI.sub("", text)).strip()


def node(
    name: str,
    zone: str = "zone-a",
    *,
    cpu: str = "4",
    memory: str = "16Gi",
    pods: int = 110,
    taints: list[dict[str, str]] | None = None,
    labels: dict[str, str] | None = None,
    unschedulable: bool = False,
) -> dict[str, Any]:
    return {
        "kind": "Node",
        "metadata": {"name": name, "labels": {ZONE: zone, **(labels or {})}},
        "spec": {"taints": taints or [], "unschedulable": unschedulable},
        "status": {"allocatable": {"cpu": cpu, "memory": memory, "pods": str(pods)}},
    }


def pod(
    name: str,
    on: str,
    *,
    ns: str = "app",
    app: str | None = None,
    cpu: str = "500m",
    memory: str = "1Gi",
    labels: dict[str, str] | None = None,
    owner: tuple[str, str] | None = None,
    ready: bool = True,
    spec: dict[str, Any] | None = None,
    phase: str = "Running",
) -> dict[str, Any]:
    all_labels = dict(labels or {})
    if app:
        all_labels["app"] = app
    meta: dict[str, Any] = {"name": name, "namespace": ns, "labels": all_labels}
    if owner:
        meta["ownerReferences"] = [{"kind": owner[0], "name": owner[1], "controller": True}]
    body: dict[str, Any] = {
        "nodeName": on,
        "containers": [{"name": "c", "resources": {"requests": {"cpu": cpu, "memory": memory}}}],
    }
    body.update(spec or {})
    return {
        "kind": "Pod",
        "metadata": meta,
        "spec": body,
        "status": {"phase": phase, "conditions": [{"type": "Ready", "status": str(ready)}]},
    }


def deployment(name: str, replicas: int, ns: str = "app") -> list[dict[str, Any]]:
    """A Deployment plus its ReplicaSet; pods use ``owner=("ReplicaSet", f"{name}-rs")``."""
    return [
        {
            "kind": "Deployment",
            "metadata": {"name": name, "namespace": ns},
            "spec": {"replicas": replicas},
        },
        {
            "kind": "ReplicaSet",
            "metadata": {
                "name": f"{name}-rs",
                "namespace": ns,
                "ownerReferences": [{"kind": "Deployment", "name": name, "controller": True}],
            },
            "spec": {"replicas": replicas},
        },
    ]


def pdb(
    name: str,
    app: str,
    *,
    ns: str = "app",
    min_available: Any = None,
    max_unavailable: Any = None,
    selector: dict[str, Any] | None = None,
) -> dict[str, Any]:
    spec: dict[str, Any] = {"selector": selector or {"matchLabels": {"app": app}}}
    if min_available is not None:
        spec["minAvailable"] = min_available
    if max_unavailable is not None:
        spec["maxUnavailable"] = max_unavailable
    return {
        "kind": "PodDisruptionBudget",
        "metadata": {"name": name, "namespace": ns},
        "spec": spec,
    }


def web(name: str, nodes: list[str], *, replicas: int | None = None, **kwargs: Any) -> list[dict]:
    """A Deployment with one pod per entry of ``nodes``."""
    items = deployment(name, replicas or len(nodes))
    for index, target in enumerate(nodes):
        items.append(
            pod(f"{name}-{index}", target, app=name, owner=("ReplicaSet", f"{name}-rs"), **kwargs)
        )
    return items


def cluster(items: list[dict[str, Any]]) -> Snapshot:
    return snapshot_from_object({"kind": "List", "items": items})


def spread(name: str) -> dict[str, Any]:
    """Pod spec extras: required anti-affinity on the hostname, so replicas never share a node."""
    return {
        "affinity": {
            "podAntiAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": [
                    {"labelSelector": {"matchLabels": {"app": name}}, "topologyKey": HOSTNAME}
                ]
            }
        }
    }
