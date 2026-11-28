"""Cluster snapshot model: loading ``kubectl get -o json`` lists and exact quantity parsing."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from fractions import Fraction
from pathlib import Path
from typing import Any

import yaml

HOSTNAME_KEY = "kubernetes.io/hostname"
ZONE_KEY = "topology.kubernetes.io/zone"
MIRROR_POD_ANNOTATION = "kubernetes.io/config.mirror"
DEFAULT_POD_CAPACITY = 110
NODE_NAME_FIELD = "metadata.name"


class QuantityError(ValueError):
    """A resource quantity that Kubernetes would not accept."""


class SnapshotError(ValueError):
    """A snapshot that is malformed or missing something the planner needs."""


# --------------------------------------------------------------------------- quantities

_DECIMAL_SUFFIX = {
    "n": Fraction(1, 10**9),
    "u": Fraction(1, 10**6),
    "m": Fraction(1, 1000),
    "": Fraction(1),
    "k": Fraction(10**3),
    "M": Fraction(10**6),
    "G": Fraction(10**9),
    "T": Fraction(10**12),
    "P": Fraction(10**15),
    "E": Fraction(10**18),
}
_BINARY_SUFFIX = {
    "Ki": Fraction(2**10),
    "Mi": Fraction(2**20),
    "Gi": Fraction(2**30),
    "Ti": Fraction(2**40),
    "Pi": Fraction(2**50),
    "Ei": Fraction(2**60),
}
_QUANTITY = re.compile(r"^(?P<num>\d+(?:\.\d*)?|\.\d+)(?P<suffix>[A-Za-z]*)(?P<exp>[+-]?\d+)?$")


def _quantity(value: Any) -> Fraction:
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        raise QuantityError(f"not a quantity: {value!r}")
    text = str(value).strip()
    match = _QUANTITY.match(text)
    if match is None:
        raise QuantityError(f"invalid quantity: {text!r}")
    number = Fraction(match["num"])
    suffix = match["suffix"]
    if match["exp"] is not None:
        if suffix not in ("e", "E"):
            raise QuantityError(f"invalid quantity: {text!r}")
        return number * Fraction(10) ** int(match["exp"])
    if suffix in _DECIMAL_SUFFIX:
        return number * _DECIMAL_SUFFIX[suffix]
    if suffix in _BINARY_SUFFIX:
        return number * _BINARY_SUFFIX[suffix]
    raise QuantityError(f"unknown quantity suffix {suffix!r} in {text!r}")


def _ceil(value: Fraction) -> int:
    return -((-value.numerator) // value.denominator)


def parse_cpu(value: Any) -> int:
    """CPU quantity as integer millicores, rounded up like the API server does."""
    return _ceil(_quantity(value) * 1000)


def parse_bytes(value: Any) -> int:
    """Memory or storage quantity as integer bytes, rounded up."""
    return _ceil(_quantity(value))


def parse_count(value: Any) -> int:
    """Plain integer quantity such as a node's ``pods`` allocatable."""
    return _ceil(_quantity(value))


# --------------------------------------------------------------------------- selectors


@dataclass(frozen=True)
class Requirement:
    """One match expression; also used for node selector terms (adds Gt and Lt)."""

    key: str
    operator: str
    values: tuple[str, ...] = ()

    def matches(self, labels: Mapping[str, str]) -> bool:
        present = self.key in labels
        value = labels.get(self.key)
        if self.operator == "In":
            return present and value in self.values
        if self.operator == "NotIn":
            return not present or value not in self.values
        if self.operator == "Exists":
            return present
        if self.operator == "DoesNotExist":
            return not present
        if self.operator in ("Gt", "Lt"):
            if not present or len(self.values) != 1:
                return False
            try:
                have, want = int(value or ""), int(self.values[0])
            except ValueError:
                return False
            return have > want if self.operator == "Gt" else have < want
        raise SnapshotError(f"unsupported selector operator {self.operator!r}")


@dataclass(frozen=True)
class LabelSelector:
    match_labels: tuple[tuple[str, str], ...] = ()
    expressions: tuple[Requirement, ...] = ()

    def matches(self, labels: Mapping[str, str]) -> bool:
        if any(labels.get(key) != value for key, value in self.match_labels):
            return False
        return all(requirement.matches(labels) for requirement in self.expressions)


@dataclass(frozen=True)
class NodeSelectorTerm:
    """matchExpressions against node labels plus matchFields against ``metadata.name``.

    Like Kubernetes, a term with neither matches no node.
    """

    expressions: tuple[Requirement, ...]
    fields: tuple[Requirement, ...] = ()

    def matches(self, labels: Mapping[str, str], node_name: str) -> bool:
        if not self.expressions and not self.fields:
            return False
        name_fields = {NODE_NAME_FIELD: node_name}
        return all(r.matches(labels) for r in self.expressions) and all(
            r.matches(name_fields) for r in self.fields
        )


@dataclass(frozen=True)
class PodAffinityTerm:
    selector: LabelSelector | None  # None (no labelSelector) selects no pod, as in Kubernetes
    topology_key: str
    namespaces: tuple[str, ...] = ()


@dataclass(frozen=True)
class Taint:
    key: str
    value: str
    effect: str


@dataclass(frozen=True)
class Toleration:
    key: str = ""
    operator: str = "Equal"
    value: str = ""
    effect: str = ""

    def tolerates(self, taint: Taint) -> bool:
        if self.effect and self.effect != taint.effect:
            return False
        if self.operator == "Exists":
            return not self.key or self.key == taint.key
        return self.key == taint.key and self.value == taint.value


# --------------------------------------------------------------------------- objects


@dataclass(frozen=True)
class OwnerRef:
    kind: str
    name: str


@dataclass(frozen=True)
class Node:
    name: str
    labels: dict[str, str]
    taints: tuple[Taint, ...]
    unschedulable: bool
    cpu: int
    memory: int
    pods: int

    @property
    def zone(self) -> str:
        return self.labels.get(ZONE_KEY, "")


@dataclass(frozen=True)
class Pod:
    namespace: str
    name: str
    labels: dict[str, str]
    node_name: str | None
    owner: OwnerRef | None
    cpu: int
    memory: int
    node_selector: dict[str, str] = field(default_factory=dict)
    node_affinity: tuple[NodeSelectorTerm, ...] = ()
    tolerations: tuple[Toleration, ...] = ()
    anti_affinity: tuple[PodAffinityTerm, ...] = ()
    empty_dir: bool = False
    ready: bool = True
    mirror: bool = False
    generation: int = 0

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"

    @property
    def ignored_by_drain(self) -> bool:
        """DaemonSet and mirror pods are skipped by ``kubectl drain --ignore-daemonsets``."""
        return self.mirror or (self.owner is not None and self.owner.kind == "DaemonSet")


@dataclass(frozen=True)
class Controller:
    kind: str
    namespace: str
    name: str
    replicas: int | None
    owner: OwnerRef | None = None


@dataclass(frozen=True)
class Workload:
    """The topmost controller of a pod (Pod -> ReplicaSet -> Deployment)."""

    kind: str
    namespace: str
    name: str

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass(frozen=True)
class PDB:
    namespace: str
    name: str
    selector: LabelSelector | None
    min_available: int | str | None
    max_unavailable: int | str | None

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass
class Snapshot:
    nodes: dict[str, Node]
    pods: list[Pod]
    pdbs: list[PDB]
    controllers: dict[tuple[str, str, str], Controller]

    def workload_of(self, pod: Pod) -> Workload | None:
        """Resolve the controller chain; ``None`` for a bare pod."""
        owner = pod.owner
        if owner is None:
            return None
        kind, name = owner.kind, owner.name
        seen = 0
        while seen < 4:
            controller = self.controllers.get((kind, pod.namespace, name))
            if controller is None or controller.owner is None:
                break
            kind, name = controller.owner.kind, controller.owner.name
            seen += 1
        return Workload(kind, pod.namespace, name)

    def replicas_of(self, workload: Workload) -> int | None:
        controller = self.controllers.get((workload.kind, workload.namespace, workload.name))
        return None if controller is None else controller.replicas


# --------------------------------------------------------------------------- loading


def _labels(meta: Mapping[str, Any]) -> dict[str, str]:
    return {str(k): str(v) for k, v in (meta.get("labels") or {}).items()}


def _requirements(items: Iterable[Mapping[str, Any]] | None) -> tuple[Requirement, ...]:
    return tuple(
        Requirement(str(i["key"]), str(i["operator"]), tuple(str(v) for v in i.get("values") or ()))
        for i in items or ()
    )


def _selector(raw: Mapping[str, Any] | None) -> LabelSelector | None:
    if raw is None:
        return None
    labels = tuple(sorted((str(k), str(v)) for k, v in (raw.get("matchLabels") or {}).items()))
    return LabelSelector(labels, _requirements(raw.get("matchExpressions")))


def _node_term(raw: Mapping[str, Any]) -> NodeSelectorTerm:
    fields = _requirements(raw.get("matchFields"))
    for field_requirement in fields:
        if field_requirement.key != NODE_NAME_FIELD:
            raise SnapshotError(
                f"unsupported nodeSelectorTerm matchFields key {field_requirement.key!r}: "
                f"only {NODE_NAME_FIELD} is supported"
            )
        if field_requirement.operator not in ("In", "NotIn"):
            raise SnapshotError(
                f"matchFields operator {field_requirement.operator!r} is not valid "
                f"for {NODE_NAME_FIELD}: use In or NotIn"
            )
    return NodeSelectorTerm(_requirements(raw.get("matchExpressions")), fields)


def _int_or_percent(value: Any) -> int | str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise SnapshotError(f"invalid int-or-percent: {value!r}")
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if text.isdigit():
        return int(text)
    if re.fullmatch(r"\d+%", text):
        return text
    raise SnapshotError(f"invalid int-or-percent: {value!r}")


def _owner(meta: Mapping[str, Any]) -> OwnerRef | None:
    refs = meta.get("ownerReferences") or []
    chosen = next((r for r in refs if r.get("controller")), refs[0] if refs else None)
    return None if chosen is None else OwnerRef(str(chosen["kind"]), str(chosen["name"]))


def _node(item: Mapping[str, Any]) -> Node:
    meta, spec, status = item["metadata"], item.get("spec") or {}, item.get("status") or {}
    name = str(meta["name"])
    labels = _labels(meta)
    labels.setdefault(HOSTNAME_KEY, name)
    resources = status.get("allocatable") or status.get("capacity") or {}
    if "cpu" not in resources or "memory" not in resources:
        raise SnapshotError(f"node {name} has no allocatable cpu or memory")
    taints = tuple(
        Taint(str(t["key"]), str(t.get("value", "")), str(t["effect"]))
        for t in spec.get("taints") or ()
    )
    return Node(
        name=name,
        labels=labels,
        taints=taints,
        unschedulable=bool(spec.get("unschedulable")),
        cpu=parse_cpu(resources["cpu"]),
        memory=parse_bytes(resources["memory"]),
        pods=parse_count(resources.get("pods", DEFAULT_POD_CAPACITY)),
    )


def _pod_terms(terms: Iterable[Mapping[str, Any]] | None) -> tuple[PodAffinityTerm, ...]:
    result = []
    for t in terms or ():
        if t.get("namespaceSelector") is not None:
            raise SnapshotError(
                "podAntiAffinity namespaceSelector is not supported: list the namespaces explicitly"
            )
        result.append(
            PodAffinityTerm(
                _selector(t.get("labelSelector")),
                str(t["topologyKey"]),
                tuple(str(n) for n in t.get("namespaces") or ()),
            )
        )
    return tuple(result)


def _pod_ready(status: Mapping[str, Any]) -> bool:
    conditions = {c.get("type"): c.get("status") for c in status.get("conditions") or ()}
    if "Ready" in conditions:
        return conditions["Ready"] == "True"
    return status.get("phase", "Running") == "Running"


def _pod(item: Mapping[str, Any]) -> Pod | None:
    meta, spec, status = item["metadata"], item.get("spec") or {}, item.get("status") or {}
    if status.get("phase") in ("Succeeded", "Failed") or not spec.get("nodeName"):
        return None
    containers = spec.get("containers") or ()
    cpu = memory = 0
    for container in containers:
        requests = (container.get("resources") or {}).get("requests") or {}
        cpu += parse_cpu(requests.get("cpu", 0))
        memory += parse_bytes(requests.get("memory", 0))
    affinity = spec.get("affinity") or {}
    node_required = (affinity.get("nodeAffinity") or {}).get(
        "requiredDuringSchedulingIgnoredDuringExecution"
    ) or {}
    node_terms = tuple(_node_term(t) for t in node_required.get("nodeSelectorTerms") or ())
    anti = (affinity.get("podAntiAffinity") or {}).get(
        "requiredDuringSchedulingIgnoredDuringExecution"
    )
    tolerations = tuple(
        Toleration(
            str(t.get("key", "")),
            str(t.get("operator", "Equal")),
            str(t.get("value", "")),
            str(t.get("effect", "")),
        )
        for t in spec.get("tolerations") or ()
    )
    return Pod(
        namespace=str(meta.get("namespace", "default")),
        name=str(meta["name"]),
        labels=_labels(meta),
        node_name=str(spec["nodeName"]),
        owner=_owner(meta),
        cpu=cpu,
        memory=memory,
        node_selector={str(k): str(v) for k, v in (spec.get("nodeSelector") or {}).items()},
        node_affinity=node_terms,
        tolerations=tolerations,
        anti_affinity=_pod_terms(anti),
        empty_dir=any("emptyDir" in volume for volume in spec.get("volumes") or ()),
        ready=_pod_ready(status),
        mirror=MIRROR_POD_ANNOTATION in (meta.get("annotations") or {}),
    )


def _pdb(item: Mapping[str, Any]) -> PDB:
    meta, spec = item["metadata"], item.get("spec") or {}
    minimum = _int_or_percent(spec.get("minAvailable"))
    maximum = _int_or_percent(spec.get("maxUnavailable"))
    name = f"{meta.get('namespace', 'default')}/{meta['name']}"
    if (minimum is None) == (maximum is None):
        raise SnapshotError(
            f"PodDisruptionBudget {name} needs exactly one of minAvailable/maxUnavailable"
        )
    return PDB(
        namespace=str(meta.get("namespace", "default")),
        name=str(meta["name"]),
        selector=_selector(spec.get("selector")),
        min_available=minimum,
        max_unavailable=maximum,
    )


_CONTROLLER_KINDS = ("Deployment", "ReplicaSet", "StatefulSet", "DaemonSet")


def _controller(kind: str, item: Mapping[str, Any]) -> Controller:
    meta, spec = item["metadata"], item.get("spec") or {}
    replicas = None if kind == "DaemonSet" else int(spec.get("replicas", 1))
    return Controller(
        kind, str(meta.get("namespace", "default")), str(meta["name"]), replicas, _owner(meta)
    )


def snapshot_from_object(document: Any) -> Snapshot:
    """Build a snapshot from a parsed ``List`` object (or a list of objects)."""
    if isinstance(document, list):
        items = document
    elif isinstance(document, Mapping) and "items" in document:
        items = document["items"] or []
    elif isinstance(document, Mapping) and "kind" in document:
        items = [document]
    else:
        raise SnapshotError("snapshot must be a kubectl List, a list of objects or one object")
    nodes: dict[str, Node] = {}
    pods: list[Pod] = []
    pdbs: list[PDB] = []
    controllers: dict[tuple[str, str, str], Controller] = {}
    for item in items:
        if not isinstance(item, Mapping):
            raise SnapshotError("snapshot items must be objects")
        kind = item.get("kind")
        if kind == "Node":
            node = _node(item)
            nodes[node.name] = node
        elif kind == "Pod":
            pod = _pod(item)
            if pod is not None:
                pods.append(pod)
        elif kind == "PodDisruptionBudget":
            pdbs.append(_pdb(item))
        elif kind in _CONTROLLER_KINDS:
            controller = _controller(kind, item)
            controllers[(kind, controller.namespace, controller.name)] = controller
    if not nodes:
        raise SnapshotError("snapshot contains no Node objects")
    for pod in pods:
        if pod.node_name not in nodes:
            raise SnapshotError(f"pod {pod.key} runs on unknown node {pod.node_name}")
    pods.sort(key=lambda p: p.key)
    pdbs.sort(key=lambda p: p.key)
    return Snapshot(dict(sorted(nodes.items())), pods, pdbs, controllers)


def parse_snapshot(text: str) -> Snapshot:
    """Parse JSON or YAML text; multi-document YAML streams are merged into one list."""
    stripped = text.lstrip()
    if stripped.startswith(("{", "[")):
        return snapshot_from_object(json.loads(text))
    documents = [d for d in yaml.safe_load_all(text) if d is not None]
    if len(documents) == 1:
        return snapshot_from_object(documents[0])
    merged: list[Any] = []
    for document in documents:
        if isinstance(document, Mapping) and "items" in document:
            merged.extend(document["items"] or [])
        else:
            merged.append(document)
    return snapshot_from_object(merged)


def load_snapshot(path: str | Path) -> Snapshot:
    return parse_snapshot(Path(path).read_text(encoding="utf-8"))
