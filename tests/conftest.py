from __future__ import annotations

import pytest
from hypothesis import HealthCheck, settings

from drainwave import synth
from drainwave.model import Snapshot, snapshot_from_object

settings.register_profile(
    "drainwave",
    derandomize=True,
    database=None,
    deadline=None,
    max_examples=30,
    suppress_health_check=[HealthCheck.too_slow],
)
settings.load_profile("drainwave")


@pytest.fixture(scope="session")
def seed7_document() -> dict:
    return synth.generate(7)


@pytest.fixture(scope="session")
def seed7(seed7_document: dict) -> Snapshot:
    return snapshot_from_object(seed7_document)


@pytest.fixture
def seed7_file(tmp_path, seed7_document):
    path = tmp_path / "seed7.json"
    path.write_text(synth.dumps(seed7_document), encoding="utf-8")
    return path
