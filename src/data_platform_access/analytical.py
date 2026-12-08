"""Analytical serving copies read as rows: a local DuckDB database file, or MotherDuck.

A placement catalogue (:mod:`~data_platform_access.placements`) may list a table's serving copy
in an analytical engine: engine ``duckdb``, format ``table``, with a ``content_sha256`` receipt.
Such a copy is what data-platform-connectors' MotherDuck publication
(``analytical.motherduck.publication.publish``) writes: a content-addressed table
(``<table>__<parquet sha256[:12]>``), reconciled in a separate session, then accepted in the
provider's ledger, ``dpl_publications``, keyed by the dataset ID and the Parquet SHA-256 and
recording the catalogue identity, the canonical content hash, the table name and the row count.
This module registers the :class:`~data_platform_access.serving.RowReader` of those copies
(:data:`READER`): the read-only mirror of that publication's verification gate.

**Targets.** The location's provider has one of two target kinds, from local settings only
(:mod:`~data_platform_access.targets`), never from the catalogue:

* ``duckdb:<path>``, a local DuckDB database file given by an absolute path, which must exist
  and is never created. It is opened **read-only** with connectors' ``local_connector(path,
  read_only=True)``, which also turns extension auto-loading, auto-installing and community
  extensions off and locks the configuration, so the read can load nothing and reach no
  network. The ledger and the table are read in the file's own database (``current_database()``)
  and schema ``main``.
* ``motherduck:reader``, connectors' MotherDuck settings resolved from the environment
  (``MOTHERDUCK_DATABASE``, ``MOTHERDUCK_SCHEMA``, ``MOTHERDUCK_TOKEN``; no settings file), and
  connected with ``motherduck_connector`` under connectors' ``remote`` policy: SaaS mode
  (``md:<database>?saas_mode=true``), the most restrictive mode connectors documents, in which
  MotherDuck refuses local file and extension access; the token travels only in the connection's
  ``config``. Any other argument is refused. Connectors documents no read-only MotherDuck token,
  so the reader's ``least_privilege`` is ``False``, and a client that requires least privilege
  refuses the target (:class:`~data_platform_access.targets.TargetRefused`).

Nothing is opened, and no setting is resolved, until the client reads the location; then every
read opens a new session, which is closed when the read ends, whether it succeeded or not.

**The read** (:meth:`AnalyticalReader.read_rows`), the same for both kinds. A table that names
no base catalogue (``ServingTable.catalog_sha256`` is ``None``) is
:class:`~data_platform_access.errors.VerificationFailed` before any session is opened, as every
serving reader refuses it: the ledger's catalogue could not be checked. Otherwise, in one
read-only session (connectors' ``AnalyticalEngine`` with ``read_only=True``, which accepts
exactly one ``SELECT`` per call, by DuckDB's own parser, and refuses ``execute`` and
transactions):

1. the ledger entry for exactly the table's ``(dataset_id, parquet_sha256)``, by a parameterised
   ``SELECT`` over connectors' ``LEDGER``, quoted with connectors' ``quote``. Another entry, and
   in particular the newest one for the dataset (connectors' ``latest_accepted``), is never
   used: a placement pins one Parquet SHA-256, and access never picks;
2. the entry checked: its ``content_sha256`` must be the table's, its ``catalog_sha256`` the base
   catalogue's identity, and its row count the declared one (else
   :class:`~data_platform_access.errors.VerificationFailed`); no entry is a
   :class:`~data_platform_access.errors.ResolutionError`;
3. the column names and types of the table the ledger names (``AnalyticalEngine.columns``)
   checked against those a publication of the declared columns creates (:func:`declared_types`,
   as ``TablePlan.columns``), before any row is read (``VerificationFailed``);
4. the ledger's row count and the declared size checked against :data:`~data_platform_access.
   serving.MAX_SERVING_ROWS` and :data:`~data_platform_access.serving.MAX_SERVING_BYTES`
   (:class:`~data_platform_access.errors.PolicyRefused`), then the table's ``count(*)`` against
   the ledger's (``VerificationFailed``), before any row is read;
5. every row of the table, in the declared column order, as connectors' ``reconcile`` reads them
   back (``AnalyticalEngine.query``), so that a correct copy hashes as the publication did.

:func:`~data_platform_access.serving.read_serving`, which the client runs for the location, then
verifies the rows whole with :func:`~data_platform_access.content.verify_rows` (the declared
columns, the row count, the content hash) before anything is returned, and applies projections
and filters only after that. The physical table name comes from the ledger, never from the
catalogue, and is always a quoted identifier. Nothing is written: no ledger entry, no table, no
``ATTACH`` beyond what connectors' connector does.

Errors name the location by its logical names (:attr:`Location.label
<data_platform_access.placements.Location.label>`) and settings by their names, never a path,
database, token, URI or value read. The errors this reader raises itself carry no policy (a
:class:`~data_platform_access.serving.RowReader` is not given one); those of ``read_serving`` do.

DuckDB is the ``duckdb`` extra of this package (what connectors' ``duckdb`` extra installs);
MotherDuck needs no other package. Without it, building the reader is a
:class:`~data_platform_access.targets.TargetError` naming the extra. This module imports no
driver: DuckDB is imported by connectors' engine when a session opens.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from importlib.util import find_spec
from pathlib import Path
from typing import Any, Final, Literal

from data_platform_connectors.analytical.engine import (
    AnalyticalEngine,
    Connector,
    local_connector,
    motherduck_connector,
    quote,
)
from data_platform_connectors.analytical.engine import Policy as EnginePolicy
from data_platform_connectors.analytical.motherduck.publication import (
    _TYPES,
    LEDGER,
    table_exists,
)
from data_platform_connectors.analytical.motherduck.settings import TOKEN, resolve_motherduck
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.providers import Capability

from data_platform_access.errors import PolicyRefused, ResolutionError, VerificationFailed
from data_platform_access.placements import Location
from data_platform_access.serving import MAX_SERVING_BYTES, MAX_SERVING_ROWS, ServingTable
from data_platform_access.targets import (
    ReaderSpec,
    TargetError,
    TargetRefused,
    TargetSetting,
    register_reader,
)

ENGINE = "duckdb"
"""The engine of an analytical serving copy: DuckDB, locally or in MotherDuck."""
FORMAT = "table"
"""The format of a serving copy read as rows."""
DUCKDB_KIND: Final = "duckdb"
"""The target kind of a local DuckDB database file: ``duckdb:<absolute path>``."""
MOTHERDUCK_KIND: Final = "motherduck"
"""The target kind of MotherDuck: ``motherduck:reader``."""
MOTHERDUCK_ROLE = "reader"
"""The only argument a MotherDuck target takes."""
LOCAL_SCHEMA = "main"
"""The schema of a local DuckDB file's ledger and tables."""
EXTRA = "duckdb"
"""The extra of this package that installs DuckDB."""

Kind = Literal["duckdb", "motherduck"]
_LEDGER_COLUMNS = (
    "dataset_id",
    "parquet_sha256",
    "catalog_sha256",
    "content_sha256",
    "table_name",
    "row_count",
)


def declared_types(columns: Sequence[tuple[str, str]]) -> tuple[tuple[str, str], ...]:
    """The column names and types a MotherDuck publication of ``columns`` creates.

    ``columns`` are a catalogue's declared ``(name, type)`` pairs, in order; the result is
    connectors' ``TablePlan.columns`` for them (each type upper-cased), which ``reconcile``
    compares with the table's ``information_schema`` columns. A type ``TablePlan.build`` does
    not map (connectors' ``_TYPES``) raises :class:`ValueError`, naming its column.
    """
    types = tuple((name, kind.upper()) for name, kind in columns)
    for name, kind in types:
        if kind not in _TYPES:
            raise ValueError(f"No MotherDuck mapping for the declared type of column {name}.")
    return types


@dataclass(frozen=True, slots=True)
class _Entry:
    """One ledger entry, as read."""

    catalog_sha256: str
    content_sha256: str
    table: str
    rows: int


def _duckdb_installed() -> bool:
    try:
        return find_spec("duckdb") is not None
    except (ImportError, ValueError):
        return False


def _failed(location: Location, table: ServingTable, reason: str) -> VerificationFailed:
    return VerificationFailed(
        f"The {location.label} of {table.dataset_id} does not verify: {reason}. No row was read "
        "from it.",
        locations=(location.label,),
    )


def _entries(
    engine: AnalyticalEngine, database: str, schema: str, table: ServingTable
) -> tuple[_Entry, ...]:
    """The ledger entries for exactly ``table``'s dataset ID and Parquet SHA-256."""
    if not table_exists(engine, database, schema, LEDGER):
        return ()
    rows = engine.query(
        f"SELECT {', '.join(_LEDGER_COLUMNS)} "
        f"FROM {quote(database)}.{quote(schema)}.{quote(LEDGER)} "
        "WHERE dataset_id = ? AND parquet_sha256 = ?",
        (table.dataset_id, table.parquet_sha256),
    ).rows
    return tuple(
        _Entry(str(catalogue), str(content), str(name), int(count))
        for _, _, catalogue, content, name, count in rows
    )


def _require_catalogue(location: Location, table: ServingTable) -> None:
    """A table that names no base catalogue is refused before any session is opened."""
    if table.catalog_sha256 is None:
        raise VerificationFailed(
            f"The {location.label} of {table.dataset_id} is refused: the table names no base "
            "catalogue, so the ledger's catalogue cannot be checked. Nothing was read.",
            locations=(location.label,),
        )


def _check_entry(entry: _Entry, location: Location, table: ServingTable) -> None:
    """The entry must record the table's content hash, base catalogue and row count."""
    if entry.content_sha256 != table.content_sha256:
        reason = (
            "its provider's ledger records another content hash for this Parquet SHA-256 than "
            f"the table's content_sha256 {table.content_sha256}"
        )
        raise _failed(location, table, reason)
    if entry.catalog_sha256 != table.catalog_sha256:
        reason = (
            "its provider's ledger records another catalogue than the base catalogue "
            f"{table.catalog_sha256}"
        )
        raise _failed(location, table, reason)
    if entry.rows != table.rows:
        reason = (
            f"its provider's ledger records {entry.rows} row(s) where the table declares "
            f"{table.rows}"
        )
        raise _failed(location, table, reason)


def _difference(found: tuple[tuple[str, str], ...], declared: tuple[tuple[str, str], ...]) -> str:
    """Where the columns found first differ from the declared ones; only declared names shown."""
    for position, (name, kind) in enumerate(declared, 1):
        if position > len(found):
            return f"the declared column {position} ({name} {kind}) is missing"
        found_name, found_kind = found[position - 1]
        if found_name != name:
            return f"column {position} is not the declared {name}"
        if found_kind != kind:
            return f"column {position} ({name}) is not of the declared type {kind}"
    return f"{len(found) - len(declared)} column(s) follow the declared ones"


def _check_columns(
    engine: AnalyticalEngine,
    database: str,
    schema: str,
    entry: _Entry,
    location: Location,
    table: ServingTable,
) -> None:
    """The table the ledger names must hold the declared columns, in order, of their types."""
    try:
        declared = declared_types(table.columns)
    except ValueError as error:
        raise _failed(location, table, str(error).rstrip(".")) from error
    found = engine.columns(database, schema, entry.table)
    if not found:
        raise ResolutionError(
            f"The table the ledger of {location.label} names for {table.dataset_id} is not "
            "there; no other table is read.",
            locations=(location.label,),
        )
    if found != declared:
        shown = ", ".join(f"{name} {kind}" for name, kind in declared)
        reason = (
            f"the table its ledger names does not hold the declared columns ({shown}, in this "
            f"order), as {_difference(found, declared)}"
        )
        raise _failed(location, table, reason)


def _check_limits(entry: _Entry, location: Location, table: ServingTable) -> None:
    """The ledger's row count and the declared size must be within the serving limits."""
    subject = f"The {location.label} of {table.dataset_id}"
    if entry.rows > MAX_SERVING_ROWS:
        raise PolicyRefused(
            f"{subject} has {entry.rows} rows by its provider's ledger, over the "
            f"{MAX_SERVING_ROWS}-row limit of a serving read. No row was read.",
            locations=(location.label,),
        )
    if table.size_bytes > MAX_SERVING_BYTES:
        raise PolicyRefused(
            f"{subject} is {table.size_bytes} bytes (its Parquet artifact's size), over the "
            f"{MAX_SERVING_BYTES}-byte limit of a serving read. No row was read.",
            locations=(location.label,),
        )


def _read(
    engine: AnalyticalEngine,
    database: str | None,
    schema: str,
    location: Location,
    table: ServingTable,
) -> tuple[tuple[str, ...], tuple[tuple[Any, ...], ...]]:
    """The read path of both kinds, in one read-only session (see the module docstring)."""
    database = database or str(engine.scalar("SELECT current_database()"))
    entries = _entries(engine, database, schema, table)
    if not entries:
        raise ResolutionError(
            f"The ledger of {location.label} records no accepted copy of {table.dataset_id} at "
            f"Parquet SHA-256 {table.parquet_sha256}; no other entry or table is read.",
            locations=(location.label,),
        )
    if len(entries) > 1:
        reason = (
            f"its provider's ledger records {len(entries)} entries for this Parquet SHA-256, and "
            "none is chosen"
        )
        raise _failed(location, table, reason)
    (entry,) = entries
    _check_entry(entry, location, table)
    try:
        qualified = f"{quote(database)}.{quote(schema)}.{quote(entry.table)}"
    except ValueError as error:
        raise _failed(location, table, "its provider's ledger names no valid table") from error
    _check_columns(engine, database, schema, entry, location, table)
    _check_limits(entry, location, table)
    count = engine.scalar(f"SELECT count(*) FROM {qualified}")
    if count != entry.rows:
        reason = f"the table its ledger names holds {count} row(s), not {entry.rows}"
        raise _failed(location, table, reason)
    selected = ", ".join(quote(name) for name in table.column_names)
    result = engine.query(f"SELECT {selected} FROM {qualified}")
    return result.columns, result.rows


@dataclass(frozen=True, slots=True)
class AnalyticalReader:
    """The reader of one provider's analytical serving copies: a DuckDB file or MotherDuck.

    Build one with :func:`analytical_reader` from the provider's target setting. It holds a
    connector, not a connection: every :meth:`read_rows` opens a new read-only session and
    closes it. Its ``repr`` and :meth:`describe` show no path, database or token.
    """

    provider_id: str
    kind: Kind
    least_privilege: bool | None
    """``None`` for a local file (no credential); ``False`` for MotherDuck, whose token
    connectors cannot show to be read-only."""
    connector: Connector = field(repr=False, compare=False)
    """Connectors' ``local_connector`` (read-only) or ``motherduck_connector`` (SaaS mode)."""
    engine_policy: EnginePolicy = field(repr=False)
    """Connectors' ``local`` policy for a file, ``remote`` (SaaS mode) for MotherDuck."""
    database: str | None = field(default=None, repr=False)
    """MotherDuck's database; ``None`` for a file, read as its ``current_database()``."""
    schema: str = field(default=LOCAL_SCHEMA, repr=False)

    def engine(self) -> AnalyticalEngine:
        """A new read-only session, not yet connected; the caller closes it.

        Connectors' ``AnalyticalEngine`` with ``read_only=True``: every statement must be one
        ``SELECT``, by DuckDB's parser, and ``execute`` and transactions are refused. A local
        file is also opened read-only by DuckDB itself.
        """
        return AnalyticalEngine(self.engine_policy, self.connector, read_only=True)

    def read_rows(
        self, setting: TargetSetting, location: Location, table: ServingTable
    ) -> tuple[Sequence[str], Sequence[Sequence[object]]]:
        """Read every row of ``table``'s copy at ``location``, read-only: names and rows.

        ``setting`` is the target setting the reader was built from; what the read needs of it
        was kept then. The steps are the module docstring's: a table that names no base
        catalogue is refused before the session is opened, and the session is closed whatever
        happens. The rows are not verified here:
        :func:`~data_platform_access.serving.read_serving` verifies them before returning any.
        """
        if not isinstance(setting, TargetSetting) or not isinstance(location, Location):
            raise TypeError("A serving copy is read with a TargetSetting, at a Location.")
        if not isinstance(table, ServingTable):
            raise TypeError("A serving copy is read for a ServingTable.")
        if (location.provider_id, location.engine, location.format) != (
            self.provider_id,
            ENGINE,
            FORMAT,
        ):
            raise ValueError(
                f"This reader reads the {ENGINE}/{FORMAT} locations of provider "
                f"{self.provider_id}, not {location.label}."
            )
        _require_catalogue(location, table)
        with self.engine() as engine:
            return _read(engine, self.database, self.schema, location, table)

    def describe(self) -> dict[str, object]:
        """The reader as diagnostics may show it: no path, database or token."""
        return {
            "provider_id": self.provider_id,
            "engine": ENGINE,
            "format": FORMAT,
            "kind": self.kind,
            "read_only": True,
            "least_privilege": self.least_privilege,
        }


def _require_duckdb(setting: TargetSetting) -> None:
    if not _duckdb_installed():
        raise TargetError(
            f"Provider {setting.provider_id}'s target is read with DuckDB, which is not "
            f"installed: install data-platform-access with its {EXTRA} extra "
            f"(data-platform-access[{EXTRA}])."
        )


def _database_file(setting: TargetSetting) -> Path:
    path = Path(setting.argument).expanduser()
    if not path.is_absolute() or not path.is_file():
        raise TargetError(
            f"The DuckDB target of provider {setting.provider_id} is not an existing database "
            "file given by an absolute path, and a read never creates one.",
            settings=(setting.variable,),
        )
    return path


def analytical_reader(
    setting: TargetSetting, environ: Mapping[str, str], require_least_privilege: bool
) -> AnalyticalReader:
    """Build the reader of one provider's ``duckdb:<path>`` or ``motherduck:reader`` target.

    The :data:`~data_platform_access.targets.ReaderFactory` of :data:`READER`, called by
    :meth:`Targets.open <data_platform_access.targets.Targets.open>` when a location of the
    provider is about to be read. Refused with :class:`~data_platform_access.targets.
    TargetError`, naming settings and never their values: another kind; a MotherDuck argument
    other than ``reader``; DuckDB not installed (naming the extra); a path that is not absolute
    or no existing file; MotherDuck settings that connectors refuses (``resolve_motherduck``
    from ``environ``, no settings file). With ``require_least_privilege``, MotherDuck is
    :class:`~data_platform_access.targets.TargetRefused`. Nothing is opened here.
    """
    if not isinstance(setting, TargetSetting):
        raise TypeError("A reader is built from a TargetSetting.")
    provider = setting.provider_id
    if setting.kind == DUCKDB_KIND:
        _require_duckdb(setting)
        path = _database_file(setting)
        connector = local_connector(str(path), read_only=True)
        return AnalyticalReader(provider, DUCKDB_KIND, None, connector, EnginePolicy.LOCAL)
    if setting.kind != MOTHERDUCK_KIND:
        raise TargetError(
            f"Provider {provider}'s target is of a kind the {ENGINE}/{FORMAT} reader does not "
            f"know; it takes {DUCKDB_KIND}:<absolute path> or {MOTHERDUCK_KIND}:"
            f"{MOTHERDUCK_ROLE}.",
            settings=(setting.variable,),
        )
    if setting.argument != MOTHERDUCK_ROLE:
        raise TargetError(
            f"Provider {provider}'s MotherDuck target is {MOTHERDUCK_KIND}:{MOTHERDUCK_ROLE}, "
            "and nothing else.",
            settings=(setting.variable,),
        )
    _require_duckdb(setting)
    try:
        settings = resolve_motherduck(environ=environ, root=None)
    except ConfigurationError as error:
        names = (*error.missing, *error.invalid)
        raise TargetError(
            f"The MotherDuck settings of provider {provider}'s target are not usable "
            f"({', '.join(names) or 'they are incomplete'}).",
            settings=(setting.variable, *names),
        ) from error
    if require_least_privilege:
        raise TargetRefused(
            f"Provider {provider}'s target would be read with {TOKEN}, a MotherDuck token that "
            "connectors cannot show to be read-only, and least privilege is required.",
            settings=(TOKEN,),
        )
    return AnalyticalReader(
        provider,
        MOTHERDUCK_KIND,
        False,
        motherduck_connector(settings, EnginePolicy.REMOTE),
        EnginePolicy.REMOTE,
        settings.database,
        settings.schema,
    )


READER = ReaderSpec(ENGINE, FORMAT, Capability.COLUMNAR_ANALYTICS, analytical_reader)
"""The reader of ``duckdb``/``table`` locations, registered when this module is imported. A
provider registered with connectors must not document ``columnar-analytics`` as unsupported."""

register_reader(READER)
