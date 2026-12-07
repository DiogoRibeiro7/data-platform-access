"""Outputs: verified Parquet bytes as Arrow, batches, records, pandas or polars; no SQL.

Every test runs with sockets blocked. The bytes are an example table written by pyarrow here;
the client's own tests and Scenario A read tables the lakehouse curated.
"""

from __future__ import annotations

import datetime
import decimal
import io
import sys
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dataexcept import DependencyError
from support.network_guard import NetworkGuard, network_guard

from data_platform_access import outputs
from data_platform_access.outputs import Filter, SelectionError


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


def _payload() -> bytes:
    table = pa.table(
        {
            "region": ["north", "south", "north", "east"],
            "year": pa.array([2020, 2020, 2021, 2021], type=pa.int32()),
            "count": pa.array([3, 4, 5, None], type=pa.int64()),
        }
    )
    sink = io.BytesIO()
    pq.write_table(table, sink)
    return sink.getvalue()


PAYLOAD = _payload()


# Arguments, checked before anything is read --------------------------------------------------


@pytest.mark.parametrize("output", ["arrow", "batches", "pandas", "polars", "records", "path"])
def test_every_output_named_by_the_api_sketch_is_accepted(output: str) -> None:
    assert outputs.check_output(output) == output


@pytest.mark.parametrize("output", ["Arrow", "dataframe", "", None, 1, "sql"])
def test_any_other_output_is_refused(output: object) -> None:
    with pytest.raises(ValueError, match="output is one of arrow, batches, pandas"):
        outputs.check_output(output)


@pytest.mark.parametrize(
    ("columns", "error"),
    [
        ("year", TypeError),
        (b"year", TypeError),
        ({"year"}, TypeError),
        (["year", ""], TypeError),
        (["year", 1], TypeError),
        (["year", "year"], ValueError),
    ],
)
def test_a_projection_is_a_sequence_of_distinct_names(
    columns: object, error: type[Exception]
) -> None:
    with pytest.raises(error):
        outputs.check_columns(columns)


def test_a_projection_keeps_its_order() -> None:
    assert outputs.check_columns(["year", "region"]) == ("year", "region")
    assert outputs.check_columns(()) == ()


@pytest.mark.parametrize(
    ("filters", "message"),
    [
        ("year == 2020", "filters is a sequence"),
        ([["year", "==", 2020]], "Filter 1 is a"),
        ([("year", "==")], "Filter 1 is a"),
        ([("", "==", 1)], "Filter 1 names its column"),
        ([("year", "LIKE", "2%")], "Filter 1's operator is one of"),
        ([("year", "==", 2020), ("year", "=", 2020)], "Filter 2's operator"),
        ([("year", "==", None)], "never None"),
        ([("year", "==", [2020])], "never None"),
        ([("year", "in", 2020)], "compares with a list, tuple or set"),
        ([("year", "in", "2020")], "compares with a list, tuple or set"),
        ([("year", "in", [2020, None])], "never None"),
        ([("year", "in", list(range(outputs.MAX_IN_VALUES + 1)))], "lists more than"),
    ],
)
def test_malformed_filters_are_refused_before_anything_is_read(
    filters: object, message: str
) -> None:
    with pytest.raises((TypeError, ValueError), match=message):
        outputs.check_filters(filters)


def test_filters_are_never_sql() -> None:
    # A filter that looks like SQL is a value like any other: compared, never executed.
    (checked,) = outputs.check_filters([("region", "==", "north' OR '1'='1")])
    table = outputs.read_table(PAYLOAD, (), (checked,))
    assert table.num_rows == 0


@pytest.mark.parametrize("size", [0, -1, 1.5, True, "1"])
def test_a_batch_size_is_a_positive_integer(size: object) -> None:
    with pytest.raises(ValueError, match="batch_size is a positive integer"):
        outputs.check_batch_size(size)


# Projection and filters, compiled to pyarrow.compute ------------------------------------------


def _rows(filters: list[Filter], columns: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    checked = outputs.check_filters(filters)
    rows: list[dict[str, Any]] = outputs.read_table(PAYLOAD, columns, checked).to_pylist()
    return rows


@pytest.mark.parametrize(
    ("operator", "value", "years"),
    [
        ("==", 2020, [2020, 2020]),
        ("!=", 2020, [2021, 2021]),
        ("<", 2021, [2020, 2020]),
        ("<=", 2021, [2020, 2020, 2021, 2021]),
        (">", 2020, [2021, 2021]),
        (">=", 2021, [2021, 2021]),
        ("in", [2021, 2030], [2021, 2021]),
        ("in", (), []),
    ],
)
def test_each_operator_compiles_to_a_compute_expression(
    operator: str, value: object, years: list[int]
) -> None:
    filters: list[Filter] = [("year", operator, value)]  # type: ignore[list-item]
    assert [row["year"] for row in _rows(filters)] == years


def test_filters_all_hold_and_may_use_columns_the_projection_leaves_out() -> None:
    rows = _rows([("year", "==", 2020), ("region", "in", {"north", "east"})], ("count",))
    assert rows == [{"count": 3}]


def test_a_comparison_with_a_null_is_never_true() -> None:
    assert [row["region"] for row in _rows([("count", ">=", 0)])] == ["north", "south", "north"]


def test_the_projection_selects_columns_in_its_order() -> None:
    table = outputs.read_table(PAYLOAD, ("count", "region"), ())
    assert table.column_names == ["count", "region"]
    assert table.num_rows == 4


@pytest.mark.parametrize(
    "item",
    [("year", "==", "2020"), ("region", "<", 3), ("year", "in", ["a"]), ("count", "==", b"x")],
)
def test_a_value_the_column_cannot_hold_is_a_selection_error(item: Filter) -> None:
    with pytest.raises(SelectionError, match="Filter 1 compares column"):
        outputs.read_table(PAYLOAD, (), outputs.check_filters([item]))


@pytest.mark.parametrize(
    "value",
    [True, 1.5, b"x", datetime.date(2020, 1, 1), datetime.time(1), decimal.Decimal("1.5")],
)
def test_values_of_every_scalar_kind_are_accepted(value: object) -> None:
    assert outputs.check_filters([("year", "==", value)])


def test_the_referenced_columns_are_the_projection_then_the_filters() -> None:
    filters = outputs.check_filters([("year", "==", 2020), ("region", "!=", "x")])
    assert outputs.referenced(("count", "year"), filters) == ("count", "year", "region")
    assert outputs.missing(("count", "nope", "year"), ("count", "year")) == ("nope",)


# Conversions -----------------------------------------------------------------------------------


def test_arrow_batches_and_records() -> None:
    table = outputs.read_table(PAYLOAD, (), ())
    assert outputs.convert(table, "arrow") is table
    batches = outputs.convert(table, "batches")
    assert isinstance(batches, list) and all(isinstance(item, pa.RecordBatch) for item in batches)
    assert pa.Table.from_batches(batches).equals(table)
    assert outputs.convert(table, "records")[0] == {"region": "north", "year": 2020, "count": 3}
    with pytest.raises(ValueError, match="path output is not a conversion"):
        outputs.convert(table, "path")


def test_pandas_and_polars_through_their_extras() -> None:
    table = outputs.read_table(PAYLOAD, ("region", "count"), ())
    outputs.require("pandas")
    outputs.require("polars")
    frame = outputs.convert(table, "pandas")
    assert list(frame.columns) == ["region", "count"] and len(frame) == 4
    polars_frame = outputs.convert(table, "polars")
    assert polars_frame.columns == ["region", "count"] and polars_frame.height == 4


@pytest.mark.parametrize("library", ["pandas", "polars"])
def test_a_missing_extra_is_named_in_a_dependency_error(
    monkeypatch: pytest.MonkeyPatch, library: str
) -> None:
    monkeypatch.setitem(sys.modules, library, None)
    with pytest.raises(DependencyError) as raised:
        outputs.require(library)  # type: ignore[arg-type]
    assert raised.value.dependency_name == library
    assert f"data-platform-access[{library}]" in str(raised.value)
    assert isinstance(raised.value.__cause__, ImportError)
    table = outputs.read_table(PAYLOAD, (), ())
    with pytest.raises(DependencyError, match=f"needs the {library} extra"):
        outputs.convert(table, library)  # type: ignore[arg-type]


@pytest.mark.parametrize("output", ["arrow", "batches", "records", "path"])
def test_outputs_without_an_extra_need_no_library(
    monkeypatch: pytest.MonkeyPatch, output: str
) -> None:
    monkeypatch.setitem(sys.modules, "pandas", None)
    monkeypatch.setitem(sys.modules, "polars", None)
    outputs.require(output)  # type: ignore[arg-type]


def test_streaming_yields_bounded_record_batches() -> None:
    batches = list(outputs.iter_batches(PAYLOAD, ("year",), 3))
    assert [batch.num_rows for batch in batches] == [3, 1]
    assert all(batch.schema.names == ["year"] for batch in batches)
    assert sum(batch.num_rows for batch in outputs.iter_batches(PAYLOAD, (), 100)) == 4
