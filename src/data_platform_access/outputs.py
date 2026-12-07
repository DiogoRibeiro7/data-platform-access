"""Verified Parquet bytes as the output a caller asks for, with projections and filters.

The client hands this module the bytes of one table, already verified against their pinned
SHA-256, and this module never reads anything else. Arrow is the SDK's tabular representation:

* ``arrow`` - a :class:`pyarrow.Table`;
* ``batches`` - a list of :class:`pyarrow.RecordBatch`;
* ``records`` - a list of dictionaries, one per row;
* ``pandas`` - a :class:`pandas.DataFrame`, with the ``pandas`` extra;
* ``polars`` - a :class:`polars.DataFrame`, with the ``polars`` extra;
* ``path`` - the verified cache file itself; the client returns it without reading it here.

pandas and polars are imported only when their output is asked for. Without the extra, the
call fails with a :class:`dataexcept.DependencyError` that names it: :func:`require` checks
before anything is read, and :func:`convert` again before anything is converted.

There is no SQL. A filter is a ``(column, operator, value)`` triple with one of the operators
``==``, ``!=``, ``<``, ``<=``, ``>``, ``>=`` and ``in`` (whose value is a list, tuple or set),
compiled to a :mod:`pyarrow.compute` expression; several filters must all hold. ``columns``
projects the result onto the named columns, in that order; a filter may use a column that is
not projected. Values are compared as Arrow compares them, so a comparison with a null value is
never true; ``None`` is refused as a value.
"""

from __future__ import annotations

import datetime
import decimal
from collections.abc import Collection, Iterator, Sequence
from importlib import import_module
from typing import Any, Literal, cast, get_args

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from dataexcept import DependencyError

Output = Literal["arrow", "batches", "pandas", "polars", "records", "path"]
"""What a load returns."""
Operator = Literal["==", "!=", "<", "<=", ">", ">=", "in"]
"""How a filter compares a column with its value."""
Filter = tuple[str, Operator, object]
"""``(column, operator, value)``; for ``in`` the value is a list, tuple or set of values."""

OUTPUTS: tuple[str, ...] = get_args(Output)
OPERATORS: tuple[str, ...] = get_args(Operator)
EXTRAS = {"pandas": "pandas", "polars": "polars"}
"""The extra that installs each optional output library (it has the library's name)."""
DEFAULT_BATCH_SIZE = 65_536
"""Rows per record batch when streaming, unless the caller names another size."""
MAX_IN_VALUES = 100_000
"""The most values an ``in`` filter may list."""

_SCALARS = (bool, int, float, str, bytes, datetime.date, datetime.time, decimal.Decimal)


class SelectionError(ValueError):
    """A filter's value cannot be compared with its column, as the table's schema types it, or
    the output cannot hold the selection (several partitions' shards as one ``path``)."""


def check_output(output: object) -> Output:
    """Return ``output`` if it names an output, or raise :class:`ValueError`."""
    if not isinstance(output, str) or output not in OUTPUTS:
        raise ValueError(f"output is one of {', '.join(OUTPUTS)}.")
    return cast(Output, output)


def check_columns(columns: object) -> tuple[str, ...]:
    """Return the projection as a tuple of distinct column names, or raise."""
    if isinstance(columns, str | bytes) or not isinstance(columns, Sequence):
        raise TypeError("columns is a sequence of column names, such as ('year', 'value').")
    names = tuple(columns)
    if not all(isinstance(name, str) and name for name in names):
        raise TypeError("Every selected column is a nonempty name.")
    if len(set(names)) != len(names):
        raise ValueError("A column is selected once.")
    return names


def _check_value(value: object, number: int) -> None:
    if value is None or not isinstance(value, _SCALARS):
        raise TypeError(
            f"Filter {number} compares with a value of type {type(value).__name__}; a value is a "
            "bool, number, string, bytes, date, time or decimal, never None."
        )


def check_filters(filters: object) -> tuple[Filter, ...]:
    """Return the filters as a tuple of checked triples, or raise; nothing is compiled yet."""
    if isinstance(filters, str | bytes) or not isinstance(filters, Sequence):
        raise TypeError("filters is a sequence of (column, operator, value) triples.")
    checked: list[Filter] = []
    for number, item in enumerate(filters, 1):
        if not isinstance(item, tuple) or len(item) != 3:
            raise TypeError(f"Filter {number} is a (column, operator, value) triple.")
        name, operator, value = item
        if not isinstance(name, str) or not name:
            raise TypeError(f"Filter {number} names its column.")
        if operator not in OPERATORS:
            raise ValueError(f"Filter {number}'s operator is one of {', '.join(OPERATORS)}.")
        if operator == "in":
            if not isinstance(value, list | tuple | set | frozenset):
                raise TypeError(f"Filter {number} ('in') compares with a list, tuple or set.")
            if len(value) > MAX_IN_VALUES:
                raise ValueError(f"Filter {number} ('in') lists more than {MAX_IN_VALUES} values.")
            for element in value:
                _check_value(element, number)
            value = tuple(value)
        else:
            _check_value(value, number)
        checked.append((name, operator, value))
    return tuple(checked)


def check_batch_size(batch_size: object) -> int:
    """Return ``batch_size`` if it is a positive integer, or raise."""
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size is a positive integer.")
    return batch_size


def referenced(columns: Sequence[str], filters: Sequence[Filter]) -> tuple[str, ...]:
    """The columns a read needs: the projection's, then the filters', each once."""
    return tuple(dict.fromkeys((*columns, *(item[0] for item in filters))))


def compile_filters(filters: Sequence[Filter], schema: Any) -> Any:
    """Compile checked filters into one :mod:`pyarrow.compute` expression over ``schema``.

    Each value is converted to its column's Arrow type first, so a value that the column cannot
    hold (a string for an integer column, say) raises :class:`SelectionError` here, before any row
    is compared. Returns ``None`` when there is no filter.
    """
    expression: Any = None
    for number, (name, operator, value) in enumerate(filters, 1):
        kind = schema.field(name).type
        try:
            if operator == "in":
                values = pa.array(list(cast(tuple[object, ...], value)), type=kind)
            else:
                scalar = pa.scalar(value, type=kind)
        except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError, TypeError):
            raise SelectionError(
                f"Filter {number} compares column {name!r} ({kind}) with a value it cannot hold."
            ) from None
        field = pc.field(name)
        if operator == "in":
            term = field.isin(values)
        elif operator == "==":
            term = field == scalar
        elif operator == "!=":
            term = field != scalar
        elif operator == "<":
            term = field < scalar
        elif operator == "<=":
            term = field <= scalar
        elif operator == ">":
            term = field > scalar
        else:
            term = field >= scalar
        expression = term if expression is None else expression & term
    return expression


def read_table(payload: bytes, columns: Sequence[str], filters: Sequence[Filter]) -> Any:
    """Read verified Parquet bytes as an Arrow table, filtered, then projected."""
    parquet = pq.ParquetFile(pa.BufferReader(payload))
    needed = referenced(columns, filters)
    table = parquet.read(columns=list(needed) if columns else None)
    expression = compile_filters(filters, table.schema)
    if expression is not None:
        table = table.filter(expression)
    if columns:
        table = table.select(list(columns))
    return table


def read_shards(payloads: Sequence[bytes]) -> Any:
    """Read the verified Parquet shards of one table as one Arrow table, in the given order.

    Every shard must have the same schema; nothing is cast or reordered.
    """
    if not payloads:
        raise ValueError("At least one shard is read.")
    return pa.concat_tables([read_table(payload, (), ()) for payload in payloads])


def iter_batches(payload: bytes, columns: Sequence[str], batch_size: int) -> Iterator[Any]:
    """Yield verified Parquet bytes as record batches of at most ``batch_size`` rows."""
    parquet = pq.ParquetFile(pa.BufferReader(payload))
    yield from parquet.iter_batches(
        batch_size=batch_size, columns=list(columns) if columns else None
    )


def _not_installed(name: str) -> DependencyError:
    extra = EXTRAS[name]
    return DependencyError(
        name,
        f"The {name} output needs the {extra} extra, which is not installed: install "
        f"data-platform-access[{extra}], or ask for the arrow output.",
    )


def _pandas() -> Any:
    """Import pandas, or name the extra that installs it."""
    try:
        return import_module("pandas")
    except ImportError as error:
        raise _not_installed("pandas") from error


def _polars() -> Any:
    """Import polars, or name the extra that installs it."""
    try:
        return import_module("polars")
    except ImportError as error:
        raise _not_installed("polars") from error


def require(output: Output) -> None:
    """Check that the library ``output`` needs is installed, before anything is read."""
    if output == "pandas":
        _pandas()
    elif output == "polars":
        _polars()


def convert(table: Any, output: Output) -> Any:
    """Return an Arrow table as ``output`` (any output but ``path``)."""
    if output == "arrow":
        return table
    if output == "batches":
        return table.to_batches()
    if output == "records":
        return table.to_pylist()
    if output == "pandas":
        _pandas()
        return table.to_pandas()
    if output == "polars":
        return _polars().from_arrow(table)
    raise ValueError(f"The {output} output is not a conversion of a table.")


def missing(columns: Collection[str], available: Collection[str]) -> tuple[str, ...]:
    """The names in ``columns`` that are not in ``available``, in their order."""
    known = set(available)
    return tuple(name for name in columns if name not in known)
