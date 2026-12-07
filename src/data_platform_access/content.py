"""Content hashes: a table's canonical content hash, and the verification of rows against it.

A placement catalogue (:mod:`~data_platform_access.placements`) records, for each table, its
**canonical content hash** (``content_sha256``): data-platform-core's
``tables.canonical_sha256(column_names, rows)``, which is independent of row order and
normalises each driver's value types. It is exactly the hash connectors' publication plans
compute (``relational.mysql.publication``, ``document.publication``,
``analytical.motherduck.publication`` and ``google.publication``:
``canonical_sha256(source.column_names, source.rows)``) over the ``SourceTable`` that the
lakehouse's ``archive.source.source_from_catalog`` reads from the table's canonical Parquet, that
their verification gates recompute over the rows read back, and that their acceptance ledgers
record. No other hash is defined here; this module is the one place access computes and checks
it, so that the serving readers (A8 to A10) cannot diverge:

* :func:`content_sha256_of` hashes a ``SourceTable``, as the publication plans do;
* :func:`content_sha256_of_parquet` hashes a canonical Parquet file (or its verified bytes), read
  by :func:`parquet_rows` with connectors' ``read_parquet_rows`` in the table's declared column
  order, as ``source_from_catalog`` reads it. Publishers (pipelines, the control plane) use it
  to record a table's ``content_sha256``, and :meth:`DataClient.verify_placements
  <data_platform_access.client.DataClient.verify_placements>` to prove one;
* :func:`verify_rows` checks rows read from a serving copy against an :class:`ExpectedContent`:
  the column names against the table's declared columns, in order, then the row count, then
  the hash. A failure is :class:`~data_platform_access.errors.VerificationFailed`, naming the
  location by its label (logical names only), never a host, and never repeating a value read.

A subset of a table cannot be verified against the whole table's hash, so rows are verified
whole; a projection or a filter is applied afterwards, never pushed down
(:mod:`~data_platform_access.serving`).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
from data_platform_connectors.parquet import read_parquet_rows
from data_platform_core.tables import PublicationError, Row, SourceTable, canonical_sha256

from data_platform_access.errors import VerificationFailed
from data_platform_access.placements import Location, Placement
from data_platform_access.policy import Policy

Columns = Sequence[str] | Sequence[tuple[str, str]]
"""A declared column contract: the names, or the catalogue's ``(name, type)`` pairs, in order."""

_SHA256 = re.compile(r"[0-9a-f]{64}")


class ContentError(ValueError):
    """A table's content cannot be hashed: it is not Parquet, it is not the declared table, or
    it holds a value the canonical hash refuses. The message never repeats a value read."""


def content_sha256_of(source: SourceTable) -> str:
    """Return the canonical content hash of ``source``, as connectors' publication plans do.

    ``canonical_sha256(source.column_names, source.rows)``: the hash a ``PublicationPlan``,
    ``DocumentPlan`` or ``TablePlan`` of data-platform-connectors records as ``content_sha256``.
    """
    if not isinstance(source, SourceTable):
        raise TypeError("The content hash is computed for a SourceTable (data_platform_core).")
    return canonical_sha256(source.column_names, source.rows)


def _names(columns: Columns) -> tuple[str, ...]:
    """The column names of a declared contract."""
    if isinstance(columns, str | bytes) or not isinstance(columns, Sequence):
        raise TypeError("columns is a sequence of column names, or of (name, type) pairs.")
    names = tuple(item[0] if isinstance(item, tuple) else item for item in columns)
    if not all(isinstance(name, str) and name for name in names):
        raise TypeError("Every declared column has a nonempty name.")
    return names


def parquet_rows(
    source: Path | str | bytes, *, columns: Columns | None = None, rows: int | None = None
) -> tuple[tuple[str, ...], tuple[Row, ...]]:
    """Read a Parquet table's column names and rows as connectors' ``read_parquet_rows`` does.

    ``source`` is a file, or its bytes (the client passes the bytes it verified, so that what is
    hashed is what was verified). ``columns`` is the table's declared contract and ``rows`` its
    declared row count; without them the file's own column order and row count are used. Then
    ``read_parquet_rows`` reads every row in that column order and checks the names, the count
    and that every number is finite, exactly as the lakehouse's ``archive.source.
    source_from_catalog`` reads a ``SourceTable``. A file that is not Parquet, or not the
    declared table, raises :class:`ContentError`; a file that cannot be opened, its ``OSError``.
    """
    opener: Callable[[], object]
    if isinstance(source, bytes):
        opener = partial(pa.BufferReader, source)
    elif isinstance(source, Path | str):
        opener = partial(Path, source)
    else:
        raise TypeError("A Parquet table is read from a path or from its bytes.")
    names = None if columns is None else _names(columns)
    if rows is not None and (type(rows) is not int or rows < 0):
        raise TypeError("rows is a nonnegative integer or None.")
    try:
        if names is None or rows is None:
            parquet = pq.ParquetFile(opener())
            names = tuple(parquet.schema_arrow.names) if names is None else names
            rows = parquet.metadata.num_rows if rows is None else rows
        contract = [(name, "") for name in names]
        # pyarrow.parquet.read_table, which read_parquet_rows calls, reads a path or a buffer.
        values = read_parquet_rows(cast(Path, opener()), contract, cast(int, rows))
    except PublicationError as error:
        raise ContentError(
            f"The Parquet table is not the declared table, as connectors' read_parquet_rows "
            f"reads it: {error}"
        ) from error
    except pa.ArrowException as error:
        raise ContentError(
            f"The table is not a Parquet file that can be read ({type(error).__name__})."
        ) from error
    return names, values


def content_sha256_of_parquet(
    path: Path | str | bytes, *, columns: Columns | None = None, rows: int | None = None
) -> str:
    """Return the canonical content hash of a Parquet table: what a placement records.

    The rows are read by :func:`parquet_rows` (connectors' ``read_parquet_rows``, in the declared
    column order when ``columns`` is given, else the file's), then hashed as
    :func:`content_sha256_of` hashes a ``SourceTable``: the hash a publication plan computes for
    the ``SourceTable`` that ``source_from_catalog`` reads from the same Parquet. A publisher
    gives the catalogue entry's contract (``entry.definition.columns`` and ``entry.rows``), so
    that a file with other columns or rows is refused rather than hashed. ``path`` may be the
    file's bytes. Raises :class:`ContentError`.
    """
    names, values = parquet_rows(path, columns=columns, rows=rows)
    try:
        return canonical_sha256(names, values)
    except PublicationError as error:
        message = f"The table holds a value the canonical hash refuses: {error}"
        raise ContentError(message) from error


@dataclass(frozen=True, slots=True, kw_only=True)
class ExpectedContent:
    """What the rows of one serving copy must be, and how a failure names them.

    Make one with :meth:`of`, from a table's :class:`~data_platform_access.placements.Placement`
    and the location read, or directly.
    """

    label: str
    """The location's label (:attr:`Location.label <data_platform_access.placements.Location.
    label>`): logical names only, never a target."""
    columns: tuple[str, ...]
    """The table's declared column names, in order."""
    content_sha256: str
    """The table's canonical content hash."""
    rows: int | None = None
    """The table's declared row count, or ``None`` to check the hash alone."""
    policy: Policy | None = None
    """The policy the read ran under, for the error."""
    locations: tuple[str, ...] = ()
    """The locations tried, for the error; the label alone when empty."""

    def __post_init__(self) -> None:
        if not isinstance(self.label, str) or not self.label:
            raise TypeError("label is the location's nonempty label.")
        if not isinstance(self.columns, tuple) or not self.columns:
            raise TypeError("columns is a nonempty tuple of the declared column names.")
        _names(self.columns)
        if not isinstance(self.content_sha256, str) or not _SHA256.fullmatch(self.content_sha256):
            raise ValueError("content_sha256 is a full lowercase SHA-256.")
        if self.rows is not None and (type(self.rows) is not int or self.rows < 0):
            raise TypeError("rows is a nonnegative integer or None.")
        if self.policy is not None and not isinstance(self.policy, Policy):
            raise TypeError("policy is a Policy or None.")
        if not isinstance(self.locations, tuple) or not all(
            isinstance(item, str) for item in self.locations
        ):
            raise TypeError("locations is a tuple of location labels.")

    @classmethod
    def of(
        cls,
        placement: Placement,
        location: Location,
        *,
        policy: Policy | None = None,
        locations: tuple[str, ...] = (),
    ) -> ExpectedContent:
        """The content a serving copy of ``placement``'s table at ``location`` must hold.

        ``location`` must be one of the table's locations, its receipt must have verified the
        table's content (``content_sha256``), and the table must record that hash. The declared
        columns and row count are the base entry's.
        """
        if not isinstance(placement, Placement) or not isinstance(location, Location):
            raise TypeError("The expected content is of a Placement and one of its Locations.")
        if location not in placement.locations:
            raise ValueError(f"The table {placement.dataset_id} lists no {location.label}.")
        receipt = location.receipt
        if receipt.verified != "content_sha256" or placement.content_sha256 is None:
            raise ValueError(
                f"The {location.label} of {placement.dataset_id} has no content receipt: it is "
                "a copy of the Parquet artifact, verified by its bytes, and never read as rows."
            )
        if receipt.sha256 != placement.content_sha256:
            raise ValueError(
                f"The receipt of the {location.label} of {placement.dataset_id} differs from "
                "the table's content_sha256."
            )
        entry = placement.entry
        return cls(
            label=location.label,
            columns=tuple(name for name, _ in entry.definition.columns),
            content_sha256=placement.content_sha256,
            rows=entry.rows,
            policy=policy,
            locations=locations,
        )


def _failed(
    expected: ExpectedContent, reason: str, cause: BaseException | None = None
) -> VerificationFailed:
    return VerificationFailed(
        f"The rows read from {expected.label} do not verify: {reason}. Nothing read from it is "
        "returned.",
        policy=expected.policy,
        locations=expected.locations or (expected.label,),
        cause=cause,
    )


def _difference(names: tuple[str, ...], declared: tuple[str, ...]) -> str:
    """Where the columns read first differ from the declared ones; only declared names shown."""
    for position, name in enumerate(declared, 1):
        if position > len(names):
            return f"the declared column {position} ({name}) is missing"
        if names[position - 1] != name:
            where = "elsewhere" if name in names else "missing"
            return f"column {position} is not the declared {name}, which is {where}"
    return f"{len(names) - len(declared)} column(s) follow the declared ones"


def verify_rows(
    column_names: Sequence[str], rows: Sequence[Sequence[object]], expected: ExpectedContent
) -> None:
    """Verify rows read from a serving copy against the table's declared columns and content.

    In order: ``column_names`` must be the declared columns, in the declared order; every row
    must hold one value per column; the row count must be the declared one (when
    ``expected.rows`` is set); and core's ``canonical_sha256(column_names, rows)`` must equal
    ``expected.content_sha256``. Each failure raises
    :class:`~data_platform_access.errors.VerificationFailed`, naming the location by its label
    and the policy, never a host, a credential or a value read. Verified rows are the caller's
    to return whole, and only then to project or filter.
    """
    if not isinstance(expected, ExpectedContent):
        raise TypeError("expected is an ExpectedContent.")
    if (
        isinstance(column_names, str | bytes)
        or not isinstance(column_names, Sequence)
        or not all(isinstance(name, str) for name in column_names)
    ):
        raise _failed(expected, "the column names read are not a sequence of names")
    names = tuple(column_names)
    if names != expected.columns:
        reason = (
            f"it has {len(names)} column(s) where the table declares {len(expected.columns)} "
            f"({', '.join(expected.columns)}, in this order), and "
            f"{_difference(names, expected.columns)}"
        )
        raise _failed(expected, reason)
    if isinstance(rows, str | bytes) or not isinstance(rows, Sequence):
        raise _failed(expected, "the rows read are not a sequence of rows")
    values: list[Row] = []
    for number, row in enumerate(rows, 1):
        if isinstance(row, str | bytes) or not isinstance(row, Sequence) or len(row) != len(names):
            raise _failed(expected, f"row {number} does not hold one value per declared column")
        values.append(tuple(row))
    if expected.rows is not None and len(values) != expected.rows:
        reason = f"it has {len(values)} row(s) where the table declares {expected.rows}"
        raise _failed(expected, reason)
    try:
        found = canonical_sha256(names, values)
    except PublicationError as error:
        reason = f"a value cannot be hashed ({type(error).__name__})"
        raise _failed(expected, reason, error) from error
    if found != expected.content_sha256:
        reason = (
            f"its canonical content hash is {found}, not the table's content_sha256 "
            f"{expected.content_sha256}"
        )
        raise _failed(expected, reason)
