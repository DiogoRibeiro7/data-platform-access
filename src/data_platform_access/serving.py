"""Serving copies read as rows: the contract the readers of A8 to A10 implement, and its read.

A placement catalogue (:mod:`~data_platform_access.placements`) may list a table's ``serving``
copy in another engine and format (a relational table, a document collection, an analytical
table) whose receipt verified the table's canonical content hash, ``content_sha256``. Such a copy
has no Parquet bytes to verify: it is read as rows, and the rows are verified against that hash
on every read (:func:`~data_platform_access.content.verify_rows`).

* A :class:`RowReader` is what the reader of such an engine and format gives: built by its
  :class:`~data_platform_access.targets.ReaderSpec`'s factory from the provider's local target
  setting (:mod:`~data_platform_access.targets`), it reads **the whole table**, read-only, given
  the target setting, the location and the table (:class:`ServingTable`: its identity and
  declared columns), and returns ``(column_names, rows)``. It takes no projection, filter, limit
  or query: a subset of a table cannot be verified against the whole table's hash.
* :func:`read_serving` runs a :class:`RowReader` for one location of a
  :class:`~data_platform_access.placements.Placement`. It checks the table's declared size and
  row count against the limits before reading (:func:`check_limits`), verifies the rows with
  :func:`~data_platform_access.content.verify_rows`, and returns a ``pyarrow.Table`` in the
  declared column order and types, with :class:`~data_platform_access.result.RetrievalMetadata`
  of schema version 2 (``role`` ``serving``, the location's ``provider_id``, ``transport``
  ``archive``, ``content_sha256``). Projections and filters are applied **after** verification,
  never pushed down to the reader.

Under the router (:mod:`~data_platform_access.router`), rows that do not verify are
:class:`~data_platform_access.errors.VerificationFailed`, so ``preferred`` may move on to the
next location as it does after any failed location, and ``canonical`` and ``remote`` try
nothing else; a limit refused is a :class:`~data_platform_access.errors.PolicyRefused`, which
stops every policy. Errors name the location by its logical names only, never a host, a
credential, a bucket or a query string, and never repeat a reader's own message.

The client (:meth:`DataClient.load <data_platform_access.client.DataClient.load>` and
``stream``) runs :func:`read_serving` for every serving location with a content receipt that the
router reaches, with the reader registered for its engine and format
(:func:`~data_platform_access.targets.register_reader`) and built by
:meth:`Targets.open <data_platform_access.targets.Targets.open>`. This module registers no
reader; A8 to A10 register theirs, with the capability each needs, and nothing else.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

import pyarrow as pa
from data_platform_core.tables import Row

from data_platform_access import outputs
from data_platform_access.cache import MAX_ARTIFACT_BYTES
from data_platform_access.content import ExpectedContent, verify_rows
from data_platform_access.errors import (
    AccessError,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
    shown,
)
from data_platform_access.outputs import Filter
from data_platform_access.placements import Location, Placement
from data_platform_access.policy import Policy, require_routed
from data_platform_access.result import RetrievalMetadata, Retrieved
from data_platform_access.targets import TargetSetting

MAX_SERVING_BYTES = MAX_ARTIFACT_BYTES
"""The largest table read from a serving copy, by its Parquet artifact's declared size: the
cache's limit for a Parquet entry, as the same table read from its canonical location."""
MAX_SERVING_ROWS = 2_000_000
"""The most rows read from a serving copy: the lakehouse catalogue's own bound on a table."""
SERVING_POLICIES = frozenset({Policy.PREFERRED, Policy.REMOTE})
"""The policies under which a serving copy may be read: ``offline`` reads the cache only, and
``canonical`` and ``local`` the canonical location, which is always the Parquet artifact."""
ARROW_TYPES: dict[str, Any] = {
    "VARCHAR": pa.string(),
    "BIGINT": pa.int64(),
    "INTEGER": pa.int32(),
    "DOUBLE": pa.float64(),
    "BOOLEAN": pa.bool_(),
    "DATE": pa.date32(),
    "TIMESTAMP": pa.timestamp("us"),
}
"""The Arrow type of each column type a catalogue declares, as the canonical Parquet holds it.
A declared type not listed here is inferred from the verified values."""


@dataclass(frozen=True, slots=True)
class ServingTable:
    """The table a :class:`RowReader` reads: its identity in the catalogue and its contract.

    A serving copy is found by its table's identity (connectors' publications name a copy, and
    record its acceptance, by the dataset ID and the Parquet SHA-256); its rows must be the
    declared columns, in order, and hash to ``content_sha256``.
    """

    dataset_id: str
    parquet_sha256: str
    content_sha256: str
    columns: tuple[tuple[str, str], ...]
    """The declared columns, ``(name, type)`` in order, as the base catalogue entry holds them."""
    rows: int
    """The declared row count."""
    size_bytes: int
    """The Parquet artifact's declared size."""
    catalog_sha256: str | None = None
    """A10a: the base catalogue's identity (the entry's ``catalog_sha256``, not the placement's),
    which connectors' publication ledgers record with each copy; ``None`` when not known."""
    keys: tuple[str, ...] = ()
    """A9: the declared key, the base entry's grain, in order (a document's ``_id`` is made of
    it, and a document collection's validator depends on it); empty when not given."""

    @classmethod
    def of(cls, placement: Placement) -> ServingTable:
        """The table of ``placement``, which must record its ``content_sha256``."""
        if not isinstance(placement, Placement):
            raise TypeError("A serving table is of a Placement.")
        if placement.content_sha256 is None:
            raise ValueError(
                f"The table {placement.dataset_id} records no content_sha256, so no serving "
                "copy of it can be verified as rows."
            )
        entry = placement.entry
        return cls(
            dataset_id=placement.dataset_id,
            parquet_sha256=entry.parquet_sha256,
            content_sha256=placement.content_sha256,
            columns=tuple(entry.definition.columns),
            rows=entry.rows,
            size_bytes=entry.size_bytes,
            catalog_sha256=entry.catalog_sha256,
            keys=tuple(entry.definition.grain),
        )

    @property
    def column_names(self) -> tuple[str, ...]:
        """The declared column names, in order."""
        return tuple(name for name, _ in self.columns)


@runtime_checkable
class RowReader(Protocol):
    """What the reader of a serving engine and format gives: a whole table's rows, read-only."""

    @property
    def provider_id(self) -> str:
        """The provider whose target the reader was built from."""
        ...

    @property
    def least_privilege(self) -> bool | None:
        """Whether a read-only credential is used, or ``None`` when no credential is."""
        ...

    def read_rows(
        self, setting: TargetSetting, location: Location, table: ServingTable
    ) -> tuple[Sequence[str], Sequence[Sequence[object]]]:
        """Read every row of ``table`` at ``location``, read-only: ``(column_names, rows)``.

        ``setting`` is the provider's local target setting (never shown), and ``table`` the
        table's identity and declared columns. The names are the columns as the copy holds them,
        in the order of the values in each row; every row of the table is returned, unfiltered
        and unprojected, with values of the Python types a Parquet reader gives (``str``,
        ``int``, ``float``, ``bool``, ``datetime.date``, ``datetime.datetime``, ``None``).
        """
        ...


def _locations(location: Location, locations: Sequence[str]) -> tuple[str, ...]:
    tried = tuple(locations)
    return tried if location.label in tried else (*tried, location.label)


def _check_location(placement: Placement, location: Location) -> None:
    """Refuse, as a bad argument, a location that is not a content-verified serving copy."""
    if not isinstance(placement, Placement) or not isinstance(location, Location):
        raise TypeError("A serving copy is read for a Placement and one of its Locations.")
    if location not in placement.locations:
        raise ValueError(f"The table {placement.dataset_id} lists no {location.label}.")
    if location.role != "serving" or location.receipt.verified != "content_sha256":
        raise ValueError(
            f"The {location.label} of {placement.dataset_id} is a copy of the Parquet artifact, "
            "read as bytes and verified by its SHA-256; only a serving copy with a content "
            "receipt is read as rows."
        )
    if placement.content_sha256 != location.receipt.sha256:
        raise ValueError(
            f"The receipt of the {location.label} of {placement.dataset_id} differs from the "
            "table's content_sha256."
        )


def check_limits(
    placement: Placement,
    location: Location,
    *,
    policy: Policy | str,
    max_bytes: int = MAX_SERVING_BYTES,
    max_rows: int = MAX_SERVING_ROWS,
    locations: Sequence[str] = (),
) -> Policy:
    """Refuse a serving read the policy or the limits do not allow, before anything is read.

    The policy must be ``preferred`` or ``remote``; the table's declared size (its Parquet
    artifact's) must be at most ``max_bytes`` and its declared row count at most ``max_rows``.
    Raises :class:`~data_platform_access.errors.PolicyRefused`, naming the policy and the
    location; a bad argument raises :class:`TypeError` or :class:`ValueError`. Returns the
    policy. :func:`read_serving` calls it first; a caller may call it before building a reader.
    """
    _check_location(placement, location)
    selected = require_routed(policy)
    for name, value in (("max_bytes", max_bytes), ("max_rows", max_rows)):
        if type(value) is not int or value < 1:
            raise ValueError(f"{name} is a positive integer.")
    tried = _locations(location, locations)
    subject = f"The {location.label} of {placement.dataset_id} at {placement.catalog_sha256}"
    if selected not in SERVING_POLICIES:
        raise PolicyRefused(
            f"{subject} is a serving copy, read only under preferred or remote: offline reads "
            "the cache only, and canonical and local the canonical location. Nothing was read.",
            policy=selected,
            locations=tried,
        )
    entry = placement.entry
    if entry.size_bytes > max_bytes:
        raise PolicyRefused(
            f"{subject} is {entry.size_bytes} bytes (its Parquet artifact's size), over the "
            f"{max_bytes}-byte limit of a serving read. Nothing was read.",
            policy=selected,
            locations=tried,
        )
    if entry.rows > max_rows:
        raise PolicyRefused(
            f"{subject} has {entry.rows} rows, over the {max_rows}-row limit of a serving read. "
            "Nothing was read.",
            policy=selected,
            locations=tried,
        )
    return selected


def _arrow(
    names: tuple[str, ...], declared: tuple[tuple[str, str], ...], rows: Sequence[Row]
) -> Any:
    """The verified rows as an Arrow table, in the declared column order and types."""
    arrays = []
    for index, (_, kind) in enumerate(declared):
        values = [row[index] for row in rows]
        arrays.append(pa.array(values, type=ARROW_TYPES.get(kind.upper())))
    return pa.Table.from_arrays(arrays, names=list(names))


def batches(table: Any, batch_size: int) -> Iterator[Any]:
    """Yield a verified table as Arrow record batches of at most ``batch_size`` rows."""
    yield from table.to_batches(max_chunksize=batch_size)


def read_serving(
    placement: Placement,
    location: Location,
    reader: RowReader,
    setting: TargetSetting,
    *,
    policy: Policy | str,
    columns: Sequence[str] = (),
    filters: Sequence[Filter] = (),
    max_bytes: int = MAX_SERVING_BYTES,
    max_rows: int = MAX_SERVING_ROWS,
    locations: Sequence[str] = (),
) -> Retrieved[Any]:
    """Read one serving copy of ``placement``'s table with ``reader``, verified, as Arrow.

    In order, before anything is read: the arguments (``location`` a serving copy of the table
    with a content receipt, ``reader`` a :class:`RowReader` and ``setting`` the target setting
    of the location's provider, ``columns`` and ``filters`` as ``load`` takes them, each column
    declared), then :func:`check_limits`. Then ``reader.read_rows`` reads the whole table once;
    an error it raises is a :class:`~data_platform_access.errors.ResolutionError` naming only
    its type (an :class:`~data_platform_access.errors.AccessError` it raises is raised as it
    is). The rows are verified whole with :func:`~data_platform_access.content.verify_rows`
    (the declared columns in order, the declared row count, the content hash) and converted to
    the declared Arrow types; values that verify but are not of their column's type are
    :class:`~data_platform_access.errors.VerificationFailed` as well. Only then are ``filters``
    and ``columns`` applied. ``locations`` are the locations tried before, for errors.

    The metadata is schema version 2: the placement identity as ``catalog_sha256``, the table's
    Parquet SHA-256 and size, ``content_sha256``, the location's provider and role, transport
    ``archive``, the reader's least privilege.
    """
    selected = outputs.check_columns(columns)
    conditions = outputs.check_filters(filters)
    _check_location(placement, location)
    if not isinstance(reader, RowReader):
        raise TypeError("A serving copy is read with a RowReader.")
    if not isinstance(setting, TargetSetting):
        raise TypeError("A serving copy is read with its provider's TargetSetting.")
    if setting.provider_id != location.provider_id or reader.provider_id != location.provider_id:
        raise ValueError(
            f"The reader and the target setting are those of the {location.label}'s provider, "
            "and of no other."
        )
    table = ServingTable.of(placement)
    tried = _locations(location, locations)
    chosen = check_limits(
        placement,
        location,
        policy=policy,
        max_bytes=max_bytes,
        max_rows=max_rows,
        locations=locations,
    )
    unknown = outputs.missing(outputs.referenced(selected, conditions), table.column_names)
    if unknown:
        raise ResolutionError(
            f"The table {placement.dataset_id} at {placement.catalog_sha256} has no column "
            f"{shown(unknown[0])}; nothing was read.",
            policy=chosen,
            locations=tried,
        )
    try:
        result = reader.read_rows(setting, location, table)
    except AccessError:
        raise
    except Exception as error:
        raise ResolutionError(
            f"The {location.label} could not be read ({type(error).__name__}); no other "
            "location is tried here.",
            policy=chosen,
            locations=tried,
            cause=error,
        ) from error
    expected = ExpectedContent.of(placement, location, policy=chosen, locations=tried)
    if not isinstance(result, tuple) or len(result) != 2:
        raise VerificationFailed(
            f"The reader of the {location.label} returned something other than column names "
            "and rows. Nothing read from it is returned.",
            policy=chosen,
            locations=tried,
        )
    names, rows = result
    verify_rows(names, rows, expected)
    verified = [tuple(row) for row in rows]
    try:
        arrow = _arrow(table.column_names, table.columns, verified)
    except (pa.ArrowException, TypeError, ValueError, OverflowError) as error:
        raise VerificationFailed(
            f"The rows read from {location.label} match the content hash but not the declared "
            f"column types ({type(error).__name__}). Nothing read from it is returned.",
            policy=chosen,
            locations=tried,
            cause=error,
        ) from error
    expression = outputs.compile_filters(conditions, arrow.schema)
    if expression is not None:
        arrow = arrow.filter(expression)
    if selected:
        arrow = arrow.select(list(selected))
    entry = placement.entry
    metadata = RetrievalMetadata(
        dataset_id=placement.dataset_id,
        catalog_sha256=placement.catalog_sha256,
        artifact_sha256=entry.parquet_sha256,
        content_sha256=table.content_sha256,
        size_bytes=entry.size_bytes,
        policy=chosen,
        provider_id=location.provider_id,
        role=location.role,
        transport="archive",
        from_cache=False,
        verified=True,
        least_privilege=reader.least_privilege,
    )
    return Retrieved(arrow, metadata)
