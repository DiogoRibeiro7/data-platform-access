"""Relational reads: serving copies in MySQL-protocol databases (TiDB, MySQL), verified, as Arrow.

data-platform-connectors' MySQL publication (``relational.mysql.publication``) copies a pinned
table into a MySQL-protocol database as a content-addressed table, verifies it as a separate,
read-only identity (``verify``: the type families, the row count, then core's
``canonical_sha256`` over the rows read back) and only then records it in the provider's
acceptance ledger, ``dpl_publications``, under the table's dataset ID and Parquet SHA-256, with
the content hash it verified. A placement catalogue (:mod:`~data_platform_access.placements`)
may list such a copy as a ``serving`` location of engine ``mysql`` and format ``table`` whose
receipt verified the table's ``content_sha256``. This module reads it as the read-only mirror of
that ``verify`` gate:

* :class:`MySQLTableReader` is the :class:`~data_platform_access.serving.RowReader` of engine
  ``mysql``, format ``table``, registered here with
  :func:`~data_platform_access.targets.register_reader`. Its factory, :func:`tidb_reader`, takes
  the target ``tidb:reader`` (``DATA_PLATFORM_TARGET_<PROVIDER>``): the argument names
  connectors' TiDB role, and only ``reader`` is accepted; ``writer`` and ``admin``, which can
  write, are refused (:class:`~data_platform_access.targets.TargetRefused`). The role's settings
  are resolved with connectors' ``resolve_tidb(TidbRole.READER, environ=...)`` from the
  environment the target was read from, never from a settings file or the catalogue, so TLS is
  verified for every host but this machine, as connectors require.
* A read opens a **read-only** ``MySQLClient`` (connectors' statement guard refuses anything
  but one read statement) and, through connectors' ``MySQLVerifier``, finds the ledger entry of
  exactly ``(dataset_id, parquet_sha256)``. A table that names no base catalogue
  (``ServingTable.catalog_sha256`` is ``None``) is refused before anything is read, as every
  serving reader refuses it. The entry must be that table's, record the table's
  ``content_sha256``, its base catalogue's identity (``ServingTable.catalog_sha256``) and its
  declared row count (within :data:`~data_platform_access.serving.MAX_SERVING_ROWS`), or
  nothing is read: no other entry, table or version is ever used. The
  physical table is the entry's, quoted by connectors' ``quote_identifier``. Its column type
  families must be those connectors' ``PublicationPlan`` expects for the declared columns
  (:func:`expected_families`). Only then is the whole table read with ``MySQLVerifier.
  read_rows`` in the declared column order: the publisher's own read-back, so a correct copy
  hashes exactly as it did when it was accepted.
* :func:`~data_platform_access.serving.read_serving` (run by the client for every such location
  the router reaches) then verifies the rows with :func:`~data_platform_access.content.
  verify_rows` before anything is returned.

:class:`Relational` is :attr:`DataClient.relational <data_platform_access.client.DataClient.
relational>`. Its :meth:`~Relational.select` reads one table as ``load`` does, through the same
router and policies (a ``remote`` read names its location with ``provider=``), then applies the
projection, the filters and a ``limit`` to the verified table, never in SQL: the statements a
read sends are the same with and without them. Its rows come in one order whatever the location
(see :meth:`~Relational.select`), so a limit takes the same rows from every copy.

Nothing here writes: no DDL, no DML, no ledger entry. The driver, PyMySQL, is connectors' and
access's ``mysql`` extra; it is imported by connectors' ``pymysql_connector`` when a reader first
connects, never at import, and a reader built without it is a :class:`~data_platform_access.
targets.TargetError` naming the extra. Errors name the location by its logical names and the
settings by their names; no host, user, database, password or statement appears in one.
"""

from __future__ import annotations

import importlib.util
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from data_platform_connectors.relational.mysql.client import (
    Connector,
    MySQLClient,
    pymysql_connector,
)
from data_platform_connectors.relational.mysql.publication import (
    LEDGER,
    LedgerEntry,
    MySQLVerifier,
)
from data_platform_connectors.relational.mysql.types import family, mysql_type
from data_platform_connectors.relational.tidb.settings import (
    CREDENTIALS,
    TidbRole,
    resolve_tidb,
)
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.providers import Capability

from data_platform_access.errors import PolicyRefused, ResolutionError, VerificationFailed
from data_platform_access.outputs import Filter
from data_platform_access.placements import Location
from data_platform_access.policy import Policy
from data_platform_access.result import Retrieved
from data_platform_access.serving import MAX_SERVING_ROWS, ServingTable
from data_platform_access.targets import (
    ReaderSpec,
    TargetError,
    TargetRefused,
    TargetSetting,
    register_reader,
)

if TYPE_CHECKING:
    from data_platform_access.client import DataClient

ENGINE = "mysql"
"""The engine of a MySQL-protocol serving copy (TiDB, MySQL), as a placement catalogue names it."""
FORMAT = "table"
"""The format of such a copy: one relational table."""
TARGET_KIND = "tidb"
"""The kind of the target this reader takes: ``tidb:<role>``, a connectors TiDB role."""
READER_ROLE = TidbRole.READER
"""The one role a target may name: connectors' reader identity, which holds ``SELECT`` only."""
WRITING_ROLES = frozenset({TidbRole.WRITER, TidbRole.ADMIN})
"""Connectors' roles that can write, refused as a target whatever the client requires."""
EXTRA = "mysql"
"""The extra of data-platform-access (connectors' extra of the same name) that installs PyMySQL."""
DRIVER = "pymysql"
"""The driver connectors' ``pymysql_connector`` imports when a reader first connects."""


def driver_installed() -> bool:
    """Whether PyMySQL can be imported; it is not imported here."""
    try:
        return importlib.util.find_spec(DRIVER) is not None
    except (ImportError, ValueError):
        return False


def expected_families(columns: Sequence[tuple[str, str]]) -> list[tuple[str, str]]:
    """The ``(name, type family)`` a published copy of ``columns`` has, in order.

    What connectors' ``PublicationPlan.expected_families`` computes for a source with these
    declared columns: ``family(mysql_type(kind))``. A key column of type ``VARCHAR`` is created
    as ``VARCHAR(255)`` rather than ``TEXT``, and both are of the ``text`` family, so the families
    do not depend on the table's keys. A declared type connectors do not map raises
    :class:`ValueError`.
    """
    return [(name, family(mysql_type(kind))) for name, kind in columns]


def _refused(location: Location, table: ServingTable, reason: str) -> VerificationFailed:
    return VerificationFailed(
        f"The copy of {table.dataset_id} at {location.label} is refused: {reason}. No row of it "
        "was read.",
        locations=(location.label,),
    )


def accepted_entry(verifier: MySQLVerifier, location: Location, table: ServingTable) -> LedgerEntry:
    """The ledger entry of ``table`` at ``location``, checked before any row of it is read.

    A table that names no base catalogue (``table.catalog_sha256`` is ``None``) is
    :class:`~data_platform_access.errors.VerificationFailed` before anything is read: the
    ledger's catalogue could not be checked. Then exactly the entry of ``(table.dataset_id,
    table.parquet_sha256)`` is looked up, read-only; none is
    :class:`~data_platform_access.errors.ResolutionError`. An entry of another table or Parquet
    pin, or one whose ``content_sha256`` or row count differs from the table's, or whose
    ``catalog_sha256`` is not the table's base catalogue (``ServingTable.of`` sets it from the
    base entry), is :class:`~data_platform_access.errors.VerificationFailed`; a row count over
    :data:`~data_platform_access.serving.MAX_SERVING_ROWS` is
    :class:`~data_platform_access.errors.PolicyRefused`. No other entry is ever tried.
    """
    if table.catalog_sha256 is None:
        raise VerificationFailed(
            f"The copy of {table.dataset_id} at {location.label} is refused: the table names no "
            "base catalogue, so the ledger's catalogue cannot be checked. Nothing was read.",
            locations=(location.label,),
        )
    entry = verifier.accepted(table.dataset_id, table.parquet_sha256)
    if entry is None:
        raise ResolutionError(
            f"{location.label.capitalize()} records no accepted copy of {table.dataset_id} with "
            f"Parquet {table.parquet_sha256} in its ledger ({LEDGER}); no other entry, table or "
            "version is read.",
            locations=(location.label,),
        )
    if entry.dataset_id != table.dataset_id or entry.parquet_sha256 != table.parquet_sha256:
        raise _refused(location, table, "its ledger returned the entry of another table or pin")
    if entry.content_sha256 != table.content_sha256:
        raise _refused(
            location,
            table,
            f"its ledger records the content {entry.content_sha256}, not the table's "
            f"content_sha256 {table.content_sha256}",
        )
    if entry.catalog_sha256 != table.catalog_sha256:
        raise _refused(
            location,
            table,
            f"its ledger records the catalogue {entry.catalog_sha256}, not the table's base "
            f"catalogue {table.catalog_sha256}",
        )
    if entry.rows > MAX_SERVING_ROWS:
        raise PolicyRefused(
            f"The copy of {table.dataset_id} at {location.label} has {entry.rows} rows in its "
            f"ledger, over the {MAX_SERVING_ROWS}-row limit of a serving read. Nothing was read.",
            locations=(location.label,),
        )
    if entry.rows != table.rows:
        raise _refused(
            location,
            table,
            f"its ledger records {entry.rows} row(s) where the table declares {table.rows}",
        )
    return entry


def _family_difference(
    actual: Sequence[tuple[str, str]], expected: Sequence[tuple[str, str]]
) -> str:
    """Where the copy's columns first differ from the expected ones; only declared names shown."""
    if len(actual) != len(expected):
        return f"it has {len(actual)} column(s) where the table declares {len(expected)}"
    for position, ((name, kind), (declared, wanted)) in enumerate(
        zip(actual, expected, strict=True), 1
    ):
        if name != declared:
            return f"column {position} is not the declared {declared}"
        if kind != wanted:
            return f"column {position} ({declared}) is of the {kind} family, not {wanted}"
    return "its columns differ"


def check_families(
    verifier: MySQLVerifier, physical: str, location: Location, table: ServingTable
) -> None:
    """Refuse, before any row is read, a copy whose column type families are not expected.

    The copy's ``(name, family(column_type))`` in ordinal order must equal
    :func:`expected_families` of the declared columns, as connectors' ``verify`` gate requires
    of a publication; a difference, or a declared type connectors do not map, is
    :class:`~data_platform_access.errors.VerificationFailed`.
    """
    try:
        expected = expected_families(table.columns)
    except ValueError:
        raise _refused(
            location, table, "the table declares a column type with no MySQL mapping"
        ) from None
    actual = [(name, family(kind)) for name, kind in verifier.column_types(physical)]
    if actual != expected:
        raise _refused(location, table, f"{_family_difference(actual, expected)}")


def _booleans(columns: Sequence[tuple[str, str]], rows: Sequence[Sequence[object]]) -> list[Any]:
    """The rows, with each ``BOOLEAN`` column's ``0`` and ``1`` as ``False`` and ``True``.

    MySQL holds a ``BOOLEAN`` as ``TINYINT(1)``, which the driver returns as ``0`` or ``1``,
    where a Parquet reader gives a ``bool``. Core's ``canonical_value`` hashes a ``bool`` as its
    integer, so this changes no hash; every other value, ``2`` included, is left as read, and
    verified as read.
    """
    flags = [index for index, (_, kind) in enumerate(columns) if kind.strip().upper() == "BOOLEAN"]
    if not flags:
        return [tuple(row) for row in rows]
    converted: list[Any] = []
    for row in rows:
        values = list(row)
        for index in flags:
            value = values[index]
            if type(value) is int and value in (0, 1):
                values[index] = bool(value)
        converted.append(tuple(values))
    return converted


def read_table(
    verifier: MySQLVerifier, location: Location, table: ServingTable
) -> tuple[tuple[str, ...], list[Any]]:
    """Read ``table``'s copy through ``verifier``: its ledger entry, its types, then every row.

    :func:`accepted_entry`, then :func:`check_families` on the entry's table, then
    ``verifier.read_rows(entry.table, declared column names)``: one ``SELECT`` of the declared
    columns, in order, of the whole table, with no condition, order or limit. Returns the
    declared column names and the rows (``BOOLEAN`` columns as ``bool``).
    """
    entry = accepted_entry(verifier, location, table)
    check_families(verifier, entry.table, location, table)
    rows = verifier.read_rows(entry.table, table.column_names)
    return table.column_names, _booleans(table.columns, rows)


@dataclass(frozen=True, slots=True)
class MySQLTableReader:
    """The :class:`~data_platform_access.serving.RowReader` of a MySQL-protocol serving copy.

    ``connector`` connects as the provider's reader identity (connectors'
    ``pymysql_connector``); each read opens a read-only ``MySQLClient`` over it and closes it
    after. Built by :func:`tidb_reader`.
    """

    provider_id: str
    connector: Connector = field(repr=False)
    least_privilege: bool | None = True
    """The reader role's own identity, which holds ``SELECT`` only."""

    def read_rows(
        self, setting: TargetSetting, location: Location, table: ServingTable
    ) -> tuple[Sequence[str], Sequence[Sequence[object]]]:
        """Read every row of ``table``'s copy at ``location``, read-only (:func:`read_table`)."""
        if not isinstance(table, ServingTable) or not isinstance(location, Location):
            raise TypeError("A relational copy is read for a Location and a ServingTable.")
        client = MySQLClient(self.connector, read_only=True, pool_size=1)
        try:
            return read_table(MySQLVerifier(client), location, table)
        finally:
            client.close()


def tidb_reader(
    setting: TargetSetting, environ: Mapping[str, str], require_least_privilege: bool
) -> MySQLTableReader:
    """Build the reader of one provider's ``tidb:reader`` target; nothing is connected.

    The target's argument must be ``reader``: ``writer`` and ``admin`` raise
    :class:`~data_platform_access.targets.TargetRefused`, and so does a reader user that is the
    environment's writer user (``TIDB_WRITER_USER``), whatever ``require_least_privilege`` says;
    any other kind or argument raises :class:`~data_platform_access.targets.TargetError`. Then
    PyMySQL must be installed (the ``mysql`` extra), and connectors' ``resolve_tidb`` must
    resolve the reader role from ``environ`` alone (``TIDB_HOST``, ``TIDB_DATABASE``,
    ``TIDB_READER_USER``, ``TIDB_READER_PASSWORD``, and optionally ``TIDB_PORT``,
    ``TIDB_SSL_VERIFY_CERT``, ``TIDB_SSL_VERIFY_IDENTITY`` and ``TIDB_CA_PATH``; TLS can be
    turned off only for this machine). Errors name the settings, never their values.
    """
    variable = setting.variable
    if setting.kind != TARGET_KIND:
        raise TargetError(
            f"Provider {setting.provider_id}'s target is of a kind the relational reader does "
            f"not know; it takes {TARGET_KIND}:{READER_ROLE.value}.",
            settings=(variable,),
        )
    roles = {role.value for role in WRITING_ROLES}
    if setting.argument in roles:
        raise TargetRefused(
            f"Provider {setting.provider_id}'s target names a TiDB role that can write; a read "
            f"uses the {READER_ROLE.value} role only ({TARGET_KIND}:{READER_ROLE.value}).",
            settings=(variable,),
        )
    if setting.argument != READER_ROLE.value:
        raise TargetError(
            f"Provider {setting.provider_id}'s target is {TARGET_KIND}:{READER_ROLE.value}, "
            "connectors' TiDB reader role; it takes no other argument.",
            settings=(variable,),
        )
    if not driver_installed():
        raise TargetError(
            f"The relational reader of provider {setting.provider_id} needs PyMySQL, which is "
            f"not installed: install data-platform-access with its {EXTRA} extra "
            f"(data-platform-access[{EXTRA}]).",
        )
    try:
        settings = resolve_tidb(READER_ROLE, environ=environ)
    except ConfigurationError as error:
        names = (*error.missing, *error.invalid)
        raise TargetError(
            f"The {READER_ROLE.value} role of provider {setting.provider_id}'s target is not "
            f"usable ({', '.join(names) or 'its settings are incomplete'}).",
            settings=(variable, *names),
        ) from error
    reader_user, _ = CREDENTIALS[READER_ROLE]
    writer_user, _ = CREDENTIALS[TidbRole.WRITER]
    if settings.user == environ.get(writer_user, "").strip():
        raise TargetRefused(
            f"Provider {setting.provider_id}'s {reader_user} is the writer identity "
            f"({writer_user}), which can write; a read uses the reader identity only.",
            settings=(reader_user, writer_user),
        )
    return MySQLTableReader(setting.provider_id, pymysql_connector(settings))


register_reader(ReaderSpec(ENGINE, FORMAT, Capability.RELATIONAL_SQL, tidb_reader))


def _limit(value: object) -> int | None:
    if value is not None and (type(value) is not int or value < 1):
        raise TypeError("limit is a positive integer or None.")
    return value


def ordered(table: Any) -> Any:
    """``table``'s rows in one order: by every column, in the table's order, ascending.

    Nulls come last (Arrow's default). Rows that compare equal on every column are identical, so
    the order does not depend on the order the location returned them in.
    """
    if table.num_columns == 0 or table.num_rows < 2:
        return table
    return table.sort_by([(name, "ascending") for name in table.column_names])


class Relational:
    """Tables read as from SQL, verified: :meth:`select`. Made by the client, as
    ``client.relational``.
    """

    def __init__(self, client: DataClient) -> None:
        self._client = client

    @property
    def client(self) -> DataClient:
        """The client whose cache, router and policy every read uses."""
        return self._client

    def select(
        self,
        dataset: str,
        *,
        version: str,
        columns: Sequence[str] = (),
        filters: Sequence[Filter] = (),
        limit: int | None = None,
        policy: Policy | str | None = None,
        provider: str | None = None,
    ) -> Retrieved[Any]:
        """Read one table at one version, verified, as a ``pyarrow.Table``; at most ``limit`` rows.

        ``version`` is a placement catalogue's identity (version 4), read through the client's
        router under its policies: a serving copy of engine ``mysql`` reached under
        ``preferred`` or ``remote`` is read whole by :class:`MySQLTableReader` and verified
        against the table's ``content_sha256``; ``provider`` names the one location ``remote``
        reads. A v1 or v2 identity reads the canonical Parquet exactly as ``load`` does, under
        ``offline``, ``canonical`` or ``local``. ``columns`` and ``filters`` are ``load``'s;
        they and ``limit`` (a positive integer, or ``None`` for every row) are applied to the
        verified table, never sent to a server.

        The rows are returned in one order whatever the location read (:func:`ordered`: by
        every column of the result, ascending, nulls last), so a ``limit`` takes the same rows
        from every copy of the same version. The metadata is ``load``'s: the location's
        provider and role, and for a serving copy the content hash it was verified by. The
        arguments are checked before anything is read.
        """
        count = _limit(limit)
        result = self._client.load(
            dataset,
            version=version,
            columns=columns,
            filters=filters,
            output="arrow",
            policy=policy,
            provider=provider,
        )
        table = ordered(result.value)
        if count is not None:
            table = table.slice(0, count)
        return Retrieved(table, result.metadata)
