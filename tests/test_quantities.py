from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from drainwave.model import QuantityError, parse_bytes, parse_count, parse_cpu


@pytest.mark.parametrize(
    ("text", "millicores"),
    [
        ("250m", 250),
        ("1.5", 1500),
        ("2", 2000),
        ("0.1", 100),
        ("100u", 1),
        ("1500000n", 2),
        ("1e3", 1000000),
    ],
)
def test_cpu_is_integer_millicores(text: str, millicores: int) -> None:
    assert parse_cpu(text) == millicores


@pytest.mark.parametrize(
    ("text", "size"),
    [
        ("512Mi", 536870912),
        ("2G", 2000000000),
        ("1Ki", 1024),
        ("1.5Gi", 1610612736),
        ("129M", 129000000),
        ("1e3", 1000),
        (1024, 1024),
    ],
)
def test_memory_is_exact_bytes(text: str | int, size: int) -> None:
    assert parse_bytes(text) == size


def test_numbers_from_json_parse_like_their_text() -> None:
    assert parse_cpu(1.5) == 1500
    assert parse_cpu(2) == 2000
    assert parse_count("110") == 110


@pytest.mark.parametrize("bad", ["5Zi", "12Mib", "abc", "", "-1", "1..5", "Mi", None, True])
def test_bad_quantities_raise_a_typed_error(bad: object) -> None:
    with pytest.raises(QuantityError):
        parse_bytes(bad)
    with pytest.raises(QuantityError):
        parse_cpu(bad)


def test_unknown_suffix_message_names_the_suffix() -> None:
    with pytest.raises(QuantityError, match="unknown quantity suffix 'Zi'"):
        parse_bytes("5Zi")


@given(st.integers(min_value=0, max_value=10**9))
def test_millicore_text_round_trips(value: int) -> None:
    assert parse_cpu(f"{value}m") == value
    assert parse_bytes(f"{value}Ki") == value * 1024
