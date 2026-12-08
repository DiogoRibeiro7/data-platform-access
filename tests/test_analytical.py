"""The reader of analytical serving copies: a local DuckDB database file, or MotherDuck.

Every copy here is published by connectors' own MotherDuck publication into a local DuckDB file
(:mod:`support.analytical_copy`), from a base the lakehouse archived; each test reads its own
copy of that file, changed through a separate writable connection where a test needs it.
MotherDuck is never reached: ``duckdb.connect`` is replaced, for ``md:`` URIs only, by a stand-in
that records the URI and configuration connectors' connector passes and opens a local copy
instead. Every test runs inside the network guard with nothing allowed.

Covered: the reader's registration and the duckdb extra; each target kind and every refusal of
its setting (``motherduck:<anything but reader>``, missing DuckDB, a missing or relative file,
missing or invalid MotherDuck settings, least privilege), none showing a path, database or
token; the exact ledger entry of the pinned table, never the newest one; each check before any
row is read (content hash, base catalogue, row count, the columns and their types, the limits,
the table's count); the read-only session and its select-only guard; nothing written; the
session closed after every read, failed or not; and MotherDuck's SaaS-mode URI, with the token
only in the connection's configuration.
"""

from __future__ import annotations

import dataclasses
import importlib.metadata
import shutil
import sys
import tomllib
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from data_platform_connectors.analytical.engine import AnalyticalEngine, AnalyticalError
from data_platform_connectors.analytical.engine import Policy as EnginePolicy
from data_platform_connectors.analytical.motherduck.publication import LEDGER, latest_accepted
from data_platform_core.config.providers import Capability
from data_platform_lakehouse.archive.catalogue import parse_manifest
from support.analytical_copy import (
    DATABASE,
    ENGINE,
    FORMAT,
    MOTHERDUCK_SETTINGS,
    SCHEMA,
    TOKEN_VALUE,
    Statements,
    copy_location,
    database_file,
    file_sha256,
    plan,
    publish_copy,
    qualified,
    record_statements,
    writable,
)
from support.curated_archive import COUNTS, DATASETS, Published, build_archive
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    NAMESPACE,
    P1,
    P2,
    artifact_key,
    isolated_providers,
    location,
    provider_copy,
    publish_placements,
    table_content,
)

from data_platform_access.analytical import (
    EXTRA,
    READER,
    AnalyticalReader,
    analytical_reader,
    declared_types,
)
from data_platform_access.cache import CacheConfig
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.content import parquet_rows
from data_platform_access.errors import (
    AccessError,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.placements import Placement, TablePlacement, key, parse
from data_platform_access.router import Router
from data_platform_access.serving import (
    MAX_SERVING_BYTES,
    MAX_SERVING_ROWS,
    ServingTable,
    read_serving,
)
from data_platform_access.targets import (
    TARGETS_VARIABLE,
    TargetError,
    TargetRefused,
    Targets,
    TargetSetting,
    reader_for,
    target_variable,
)

REPOSITORY = Path(__file__).resolve().parents[1]
VARIABLE = target_variable(P2)


@dataclass(frozen=True)
class Version:
    """One archived base, its placement catalogue (P1 canonical, P2 a DuckDB copy), its rows."""

    base: Published
    version: str
    placements: dict[str, Placement]
    rows: dict[str, tuple[tuple[str, ...], tuple[tuple[object, ...], ...]]]
    """Each table's names and rows, read from its canonical Parquet."""

    def table(self, dataset: str) -> str:
        """The physical table connectors' publication created for ``dataset``."""
        return plan(self.base, dataset).table


@dataclass(frozen=True)
class Copies:
    older: Version
    newer: Version
    """The same datasets at other Parquet pins (the second variant of the example files)."""
    p1: Path
    published: Path
    """The older version's tables, published by connectors into a database file."""
    both: Path
    """The older version's tables, then the newer version's, accepted later, in one file."""


def _version(base: Published) -> Version:
    tables = [
        TablePlacement(
            dataset,
            base.parquet(dataset),
            (location(P1, base.parquet(dataset)), copy_location(P2, base, dataset)),
            table_content(base, dataset),
        )
        for dataset in DATASETS
    ]
    version = publish_placements(base, tables)
    raw = (base.archive / f"catalog/v2/{base.catalog_sha256}.json").read_bytes()
    entries = parse_manifest(raw, base.catalog_sha256)
    catalogue = parse((base.archive / key(version)).read_bytes(), version, lambda _: entries)
    rows = {
        dataset: parquet_rows(base.archive / artifact_key(base.parquet(dataset)))
        for dataset in DATASETS
    }
    return Version(base, version, {item.dataset_id: item for item in catalogue.placements}, rows)


@pytest.fixture(scope="module")
def copies(tmp_path_factory: pytest.TempPathFactory) -> Copies:
    root = tmp_path_factory.mktemp("analytical")
    older = _version(build_archive(root / "work-0", root / "archive-0"))
    newer = _version(build_archive(root / "work-1", root / "archive-1", variant=1))
    assert NAMESPACE == "catalog/v2"
    published = database_file(root / "published")
    publish_copy(older.base, published)
    both = database_file(root / "both")
    publish_copy(older.base, both, minute=0)
    publish_copy(newer.base, both, minute=5)
    p1 = provider_copy(older.base, root / "providers" / P1)
    return Copies(older, newer, p1, published, both)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


def _copy(source: Path, directory: Path) -> Path:
    target = database_file(directory)
    target.parent.mkdir(parents=True)
    shutil.copyfile(source, target)
    return target


@pytest.fixture
def copy(tmp_path: Path, copies: Copies) -> Path:
    """This test's own copy of the published database file."""
    return _copy(copies.published, tmp_path / "copy")


@pytest.fixture
def statements(monkeypatch: pytest.MonkeyPatch) -> Statements:
    return record_statements(monkeypatch)


def _setting(kind: str, argument: str) -> TargetSetting:
    return TargetSetting(P2, VARIABLE, kind, argument)


def _local(path: Path) -> tuple[AnalyticalReader, TargetSetting]:
    setting = _setting("duckdb", str(path))
    return analytical_reader(setting, {}, False), setting


def _read(
    version: Version, dataset: str, reader: AnalyticalReader, setting: TargetSetting
) -> pa.Table:
    """The copy read and verified by read_serving, as the client reads it."""
    placement = version.placements[dataset]
    serving = placement.locations[1]
    result = read_serving(placement, serving, reader, setting, policy="remote")
    (record,) = result.records
    assert (record.schema_version, record.provider_id, record.role) == (2, P2, "serving")
    return result.value


def _sorted(table: pa.Table) -> dict[str, list[object]]:
    ordered = table.sort_by([(name, "ascending") for name in table.column_names])
    values: dict[str, list[object]] = ordered.to_pydict()
    return values


def _canonical(version: Version, dataset: str) -> dict[str, list[object]]:
    names, rows = version.rows[dataset]
    columns = list(zip(*rows, strict=True)) if rows else [()] * len(names)
    return _sorted(pa.table(dict(zip(names, (list(column) for column in columns), strict=True))))


def _serving(version: Version, dataset: str) -> tuple[Placement, ServingTable]:
    placement = version.placements[dataset]
    return placement, ServingTable.of(placement)


def _read_rows(
    version: Version, dataset: str, reader: AnalyticalReader, setting: TargetSetting
) -> tuple[Any, Any]:
    placement, table = _serving(version, dataset)
    return reader.read_rows(setting, placement.locations[1], table)


def _never_shown(error: BaseException, *values: str) -> None:
    text = f"{error} {error!r}"
    for value in (TOKEN_VALUE, DATABASE, "example-token", *values):
        assert value not in text, text


# The reader, its extra and its targets ---------------------------------------------------------


def test_the_reader_of_duckdb_tables_is_registered_with_the_columnar_capability() -> None:
    assert reader_for(ENGINE, FORMAT) is READER
    assert (READER.engine, READER.format) == ("duckdb", "table")
    assert READER.capability is Capability.COLUMNAR_ANALYTICS
    assert READER.factory is analytical_reader


def test_the_duckdb_extra_installs_what_connectors_duckdb_extra_does() -> None:
    project = tomllib.loads((REPOSITORY / "pyproject.toml").read_text(encoding="utf-8"))
    poetry = project["tool"]["poetry"]
    assert poetry["dependencies"]["duckdb"] == {"version": ">=2.0.1,<3.0", "optional": True}
    assert poetry["extras"][EXTRA] == ["duckdb"]
    requires = importlib.metadata.requires("data-platform-access") or []
    ours = [item for item in requires if "duckdb" in item]
    assert ours == ['duckdb (>=2.0.1,<3.0) ; extra == "duckdb"']
    theirs = importlib.metadata.requires("data-platform-connectors") or []
    assert 'duckdb (>=2.0.1,<3.0) ; extra == "duckdb" or extra == "motherduck"' in theirs


def test_a_local_target_opens_the_file_read_only_and_describes_no_path(copy: Path) -> None:
    reader, _ = _local(copy)
    assert isinstance(reader, AnalyticalReader)
    assert (reader.provider_id, reader.kind, reader.least_privilege) == (P2, "duckdb", None)
    assert reader.engine_policy is EnginePolicy.LOCAL and reader.database is None
    assert reader.describe() == {
        "provider_id": P2,
        "engine": "duckdb",
        "format": "table",
        "kind": "duckdb",
        "read_only": True,
        "least_privilege": None,
    }
    assert str(copy) not in repr(reader) and str(copy.parent) not in str(reader.describe())


@pytest.mark.parametrize(
    "argument",
    ["missing.duckdb", "relative/example_db.duckdb", ":memory:", "md:example_db", "directory"],
)
def test_a_local_target_must_be_an_existing_file_given_by_an_absolute_path(
    tmp_path: Path, argument: str
) -> None:
    (tmp_path / "directory").mkdir()
    value = str(tmp_path / argument) if argument in {"missing.duckdb", "directory"} else argument
    with pytest.raises(TargetError, match="not an existing database file") as raised:
        analytical_reader(_setting("duckdb", value), {}, False)
    assert raised.value.settings == (VARIABLE,)
    assert P2 in str(raised.value)
    _never_shown(raised.value, value, str(tmp_path))
    assert not (tmp_path / "missing.duckdb").exists()


@pytest.mark.parametrize(
    "argument", ["writer", "admin", "READER", "reader:EXAMPLE_", "reader ", "example_db"]
)
def test_motherduck_takes_the_reader_argument_and_nothing_else(argument: str) -> None:
    with pytest.raises(TargetError, match=r"motherduck:reader, and nothing else") as raised:
        analytical_reader(_setting("motherduck", argument), MOTHERDUCK_SETTINGS, False)
    assert raised.value.settings == (VARIABLE,)
    assert argument.strip() not in str(raised.value).replace("motherduck:reader", "")
    _never_shown(raised.value)


@pytest.mark.parametrize("kind", ["s3", "local", "mysql", "md", "duck-db"])
def test_other_kinds_are_refused(kind: str) -> None:
    with pytest.raises(TargetError, match="does not know") as raised:
        analytical_reader(_setting(kind, "example"), MOTHERDUCK_SETTINGS, False)
    assert raised.value.settings == (VARIABLE,)


@pytest.mark.parametrize(("kind", "argument"), [("duckdb", "copy"), ("motherduck", "reader")])
def test_without_duckdb_a_target_is_refused_naming_the_extra(
    monkeypatch: pytest.MonkeyPatch, copy: Path, kind: str, argument: str
) -> None:
    monkeypatch.setitem(sys.modules, "duckdb", None)  # as if the extra were not installed
    value = str(copy) if argument == "copy" else argument
    with pytest.raises(TargetError, match=r"data-platform-access\[duckdb\]") as raised:
        analytical_reader(_setting(kind, value), MOTHERDUCK_SETTINGS, False)
    assert f"its {EXTRA} extra" in str(raised.value)
    _never_shown(raised.value, str(copy))


def test_motherduck_settings_come_from_the_environment_and_are_named_not_shown() -> None:
    with pytest.raises(TargetError, match="not usable") as raised:
        analytical_reader(_setting("motherduck", "reader"), {}, False)
    assert raised.value.settings == (VARIABLE, "MOTHERDUCK_TOKEN", "MOTHERDUCK_DATABASE")
    invalid = {
        **MOTHERDUCK_SETTINGS,
        "MOTHERDUCK_TOKEN": "example-token",
        "MOTHERDUCK_URI": f"md:{DATABASE}?motherduck_token={TOKEN_VALUE}",
    }
    with pytest.raises(TargetError, match="not usable") as raised:
        analytical_reader(_setting("motherduck", "reader"), invalid, False)
    assert raised.value.settings == (VARIABLE, "MOTHERDUCK_TOKEN", "MOTHERDUCK_URI")
    _never_shown(raised.value)
    assert "MOTHERDUCK_TOKEN" in str(raised.value)


def test_motherduck_is_not_least_privilege_and_refused_when_it_is_required() -> None:
    with pytest.raises(TargetRefused, match="least privilege is required") as raised:
        analytical_reader(_setting("motherduck", "reader"), MOTHERDUCK_SETTINGS, True)
    assert raised.value.settings == ("MOTHERDUCK_TOKEN",)
    _never_shown(raised.value)
    reader = analytical_reader(_setting("motherduck", "reader"), MOTHERDUCK_SETTINGS, False)
    assert (reader.kind, reader.least_privilege) == ("motherduck", False)
    assert reader.engine_policy is EnginePolicy.REMOTE
    assert reader.describe()["least_privilege"] is False
    for shown in (repr(reader), str(reader.describe())):
        assert TOKEN_VALUE not in shown and DATABASE not in shown


def test_a_local_target_needs_no_credential_so_least_privilege_does_not_refuse_it(
    copy: Path,
) -> None:
    reader = analytical_reader(_setting("duckdb", str(copy)), {}, True)
    assert reader.least_privilege is None


# The read: the exact ledger entry, then every check before any row ----------------------------


@pytest.mark.parametrize("dataset", DATASETS)
def test_a_local_copy_reads_verified_and_equal_to_the_canonical_table(
    copies: Copies, copy: Path, statements: Statements, dataset: str
) -> None:
    before = file_sha256(copy)
    reader, setting = _local(copy)
    found = _read(copies.older, dataset, reader, setting)
    assert _sorted(found) == _canonical(copies.older, dataset)
    names, _ = copies.older.rows[dataset]
    assert found.column_names == list(names)
    # Only single SELECT statements ran, and nothing was written.
    assert statements.writes == []
    assert statements.types() and set(statements.types()) == {("SELECT",)}
    assert file_sha256(copy) == before
    # The whole table was read once, in the declared column order.
    table = copies.older.table(dataset)
    selected = ", ".join(f'"{name}"' for name in names)
    assert statements.reading(table) == [
        f"SELECT count(*) FROM {qualified(table)}",
        f"SELECT {selected} FROM {qualified(table)}",
    ]


@pytest.mark.parametrize("dataset", DATASETS)
def test_the_pinned_entry_is_read_never_the_newest_one(
    tmp_path: Path, copies: Copies, statements: Statements, dataset: str
) -> None:
    both = _copy(copies.both, tmp_path / "both")
    reader, setting = _local(both)
    # The ledger accepted the newer version later, so it is the dataset's newest entry.
    with reader.engine() as engine:
        newest = latest_accepted(engine, DATABASE, SCHEMA, dataset)
    assert newest == (copies.newer.table(dataset), copies.newer.base.parquet(dataset))
    for version, other in ((copies.older, copies.newer), (copies.newer, copies.older)):
        del statements.queries[:]
        found = _read(version, dataset, reader, setting)
        assert _sorted(found) == _canonical(version, dataset)
        assert statements.reading(other.table(dataset)) == []
    assert copies.older.rows[dataset] != copies.newer.rows[dataset]


def test_without_the_pinned_entry_nothing_else_is_read(
    tmp_path: Path, copies: Copies, statements: Statements
) -> None:
    both = _copy(copies.both, tmp_path / "both")
    with writable(both) as connection:
        connection.execute(
            f"DELETE FROM {qualified(LEDGER)} WHERE parquet_sha256 = ?",
            [copies.older.base.parquet(COUNTS)],
        )
    reader, setting = _local(both)
    with pytest.raises(ResolutionError, match="records no accepted copy") as raised:
        _read_rows(copies.older, COUNTS, reader, setting)
    assert raised.value.locations == (f"location {P2} (serving, duckdb/table)",)
    _never_shown(raised.value, str(both))
    # Neither the newest entry's table nor the pinned one (still there) was read.
    assert statements.reading(copies.newer.table(COUNTS)) == []
    assert statements.reading(copies.older.table(COUNTS)) == []


def test_a_database_without_a_ledger_is_refused(tmp_path: Path, copies: Copies) -> None:
    empty = database_file(tmp_path / "empty")
    empty.parent.mkdir()
    with writable(empty) as connection:
        connection.execute("CREATE TABLE example (value INTEGER)")
    reader, setting = _local(empty)
    with pytest.raises(ResolutionError, match="records no accepted copy"):
        _read_rows(copies.older, COUNTS, reader, setting)


def _update_ledger(path: Path, assignment: str, value: object, dataset: str = COUNTS) -> None:
    with writable(path) as connection:
        connection.execute(
            f"UPDATE {qualified(LEDGER)} SET {assignment} = ? WHERE dataset_id = ?",
            [value, dataset],
        )


@pytest.mark.parametrize(
    ("column", "value", "reason"),
    [
        ("content_sha256", "f" * 64, "records another content hash"),
        ("catalog_sha256", "e" * 64, "records another catalogue"),
        ("row_count", 4, "records 4 row"),
    ],
)
def test_a_ledger_entry_that_differs_is_refused_before_the_table_is_read(
    copies: Copies, copy: Path, statements: Statements, column: str, value: object, reason: str
) -> None:
    _update_ledger(copy, column, value)
    reader, setting = _local(copy)
    with pytest.raises(VerificationFailed, match=reason) as raised:
        _read_rows(copies.older, COUNTS, reader, setting)
    assert statements.reading(copies.older.table(COUNTS)) == []
    assert raised.value.locations == (f"location {P2} (serving, duckdb/table)",)
    _never_shown(raised.value, str(copy))
    if isinstance(value, str):
        assert value not in str(raised.value)


def test_a_table_that_names_no_base_catalogue_is_refused_before_anything_is_read(
    copies: Copies, copy: Path, statements: Statements
) -> None:
    placement, table = _serving(copies.older, COUNTS)
    assert table.catalog_sha256 == copies.older.base.catalog_sha256
    local, setting = _local(copy)
    connected: list[str] = []

    def connector() -> Any:
        connected.append(P2)
        return local.connector()

    reader = dataclasses.replace(local, connector=connector)
    unknown = dataclasses.replace(table, catalog_sha256=None)
    with pytest.raises(VerificationFailed, match="names no base catalogue") as raised:
        reader.read_rows(setting, placement.locations[1], unknown)
    assert "so the ledger's catalogue cannot be checked. Nothing was read." in str(raised.value)
    assert raised.value.locations == (f"location {P2} (serving, duckdb/table)",)
    _never_shown(raised.value, str(copy))
    # No connection, no statement and so no ledger query: nothing at all was read.
    assert connected == [] and statements.queries == [] and statements.writes == []
    # The same reader connects and asks the ledger first when the table names its catalogue.
    reader.read_rows(setting, placement.locations[1], table)
    assert connected == [P2]
    assert any(f'"{LEDGER}"' in sql for sql in statements.queries), statements.queries


def test_two_entries_for_the_pin_are_refused_and_none_is_chosen(
    copies: Copies, copy: Path, statements: Statements
) -> None:
    with writable(copy) as connection:
        ledger = qualified(LEDGER)
        connection.execute(f"CREATE TABLE {qualified('ledger_copy')} AS SELECT * FROM {ledger}")
        connection.execute(f"DROP TABLE {ledger}")
        connection.execute(
            f"CREATE TABLE {ledger} AS SELECT * FROM {qualified('ledger_copy')} "
            f"UNION ALL SELECT * FROM {qualified('ledger_copy')} WHERE dataset_id = '{COUNTS}'"
        )
    reader, setting = _local(copy)
    with pytest.raises(VerificationFailed, match="2 entries for this Parquet SHA-256"):
        _read_rows(copies.older, COUNTS, reader, setting)
    assert statements.reading(copies.older.table(COUNTS)) == []


@pytest.mark.parametrize("name", ["", "missing_table"])
def test_a_ledger_that_names_no_table_there_is_refused(
    copies: Copies, copy: Path, name: str
) -> None:
    _update_ledger(copy, "table_name", name)
    reader, setting = _local(copy)
    expected = VerificationFailed if not name else ResolutionError
    with pytest.raises(expected, match=r"no valid table|is not there"):
        _read_rows(copies.older, COUNTS, reader, setting)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ('ALTER TABLE {table} DROP COLUMN "count"', r"column 3 \(count BIGINT\) is missing"),
        ('ALTER TABLE {table} DROP COLUMN "year"', "column 2 is not the declared year"),
        ('ALTER TABLE {table} ALTER "count" TYPE DOUBLE', r"column 3 \(count\) is not of the"),
        ('ALTER TABLE {table} ALTER "year" TYPE BIGINT', r"column 2 \(year\) is not of the"),
        ('ALTER TABLE {table} RENAME "region" TO "area"', "column 1 is not the declared region"),
        ("ALTER TABLE {table} ADD COLUMN extra INTEGER", "1 column.s. follow the declared ones"),
    ],
)
def test_columns_or_types_other_than_the_declared_ones_are_refused_before_any_row_is_read(
    copies: Copies, copy: Path, statements: Statements, change: str, reason: str
) -> None:
    table = copies.older.table(COUNTS)
    with writable(copy) as connection:
        connection.execute(change.format(table=qualified(table)))
    reader, setting = _local(copy)
    with pytest.raises(VerificationFailed, match=reason) as raised:
        _read_rows(copies.older, COUNTS, reader, setting)
    assert "region VARCHAR, year INTEGER, count BIGINT, in this order" in str(raised.value)
    assert statements.reading(table) == []
    assert "area" not in str(raised.value)


def test_declared_types_are_those_of_connectors_publication_plan(copies: Copies) -> None:
    for dataset in DATASETS:
        _, table = _serving(copies.older, dataset)
        assert declared_types(table.columns) == plan(copies.older.base, dataset).columns
    assert declared_types((("a", "varchar"), ("b", "Timestamp"))) == (
        ("a", "VARCHAR"),
        ("b", "TIMESTAMP"),
    )
    with pytest.raises(ValueError, match="column amount"):
        declared_types((("id", "INTEGER"), ("amount", "DECIMAL(10,2)")))


def test_a_declared_type_no_publication_maps_is_refused(
    copies: Copies, copy: Path, statements: Statements
) -> None:
    placement, table = _serving(copies.older, COUNTS)
    unmapped = dataclasses.replace(
        table, columns=(("region", "VARCHAR"), ("year", "HUGEINT"), ("count", "BIGINT"))
    )
    reader, setting = _local(copy)
    with pytest.raises(VerificationFailed, match="column year"):
        reader.read_rows(setting, placement.locations[1], unmapped)
    assert statements.reading(copies.older.table(COUNTS)) == []


def test_the_row_limit_is_checked_against_the_ledger_before_any_row_is_read(
    copies: Copies, copy: Path, statements: Statements
) -> None:
    rows = MAX_SERVING_ROWS + 1
    _update_ledger(copy, "row_count", rows)
    placement, table = _serving(copies.older, COUNTS)
    reader, setting = _local(copy)
    with pytest.raises(PolicyRefused, match=f"{rows} rows by its provider's ledger"):
        reader.read_rows(setting, placement.locations[1], dataclasses.replace(table, rows=rows))
    assert statements.reading(copies.older.table(COUNTS)) == []


def test_the_size_limit_is_checked_before_any_row_is_read(
    copies: Copies, copy: Path, statements: Statements
) -> None:
    placement, table = _serving(copies.older, COUNTS)
    reader, setting = _local(copy)
    large = dataclasses.replace(table, size_bytes=MAX_SERVING_BYTES + 1)
    with pytest.raises(PolicyRefused, match="byte limit of a serving read"):
        reader.read_rows(setting, placement.locations[1], large)
    assert statements.reading(copies.older.table(COUNTS)) == []


def test_a_table_holding_other_rows_than_its_ledger_is_refused_before_they_are_read(
    copies: Copies, copy: Path, statements: Statements
) -> None:
    table = copies.older.table(COUNTS)
    with writable(copy) as connection:
        connection.execute(f"INSERT INTO {qualified(table)} VALUES ('west', 2022, 7)")
    reader, setting = _local(copy)
    with pytest.raises(VerificationFailed, match=r"holds 4 row\(s\), not 3"):
        _read_rows(copies.older, COUNTS, reader, setting)
    assert statements.reading(table) == [f"SELECT count(*) FROM {qualified(table)}"]


def test_one_changed_cell_is_verification_failed_by_read_serving(
    copies: Copies, copy: Path
) -> None:
    table = copies.older.table(COUNTS)
    with writable(copy) as connection:
        connection.execute(f'UPDATE {qualified(table)} SET "count" = 987654321 WHERE year = 2021')
    reader, setting = _local(copy)
    names, rows = _read_rows(copies.older, COUNTS, reader, setting)  # read, not yet verified
    assert len(rows) == 3
    with pytest.raises(VerificationFailed, match="do not verify") as raised:
        _read(copies.older, COUNTS, reader, setting)
    assert raised.value.policy == "remote" and "987654321" not in str(raised.value)
    assert list(names) == ["region", "year", "count"]


# The session: read-only, select-only, closed, nothing written ----------------------------------


def test_the_session_is_read_only_and_select_only(copies: Copies, copy: Path) -> None:
    reader, _ = _local(copy)
    table = qualified(copies.older.table(COUNTS))
    with reader.engine() as engine:
        assert engine.read_only
        # DuckDB itself opened the file read-only: a write through the connection fails.
        with pytest.raises(duckdb.Error, match="read-only"):
            engine.connection.execute(f"DELETE FROM {table}")
        # Connectors' guard refuses anything but one SELECT before it runs.
        for sql in (
            f"DELETE FROM {table}",
            "CREATE TABLE example (a INTEGER)",
            "SELECT 1; SELECT 2",
        ):
            with pytest.raises(AnalyticalError, match="only one SELECT statement is accepted"):
                engine.query(sql)
        with pytest.raises(AnalyticalError, match="read-only"):
            engine.execute(f"INSERT INTO {table} VALUES ('west', 2022, 7)")
        attach = f"ATTACH '{copy.parent / 'other.duckdb'}' AS other"
        with pytest.raises(AnalyticalError, match="only one SELECT"):
            engine.query(attach)
        # No extension can be loaded or installed, and the configuration is locked.
        settings = engine.query(
            "SELECT current_setting('autoload_known_extensions'), "
            "current_setting('autoinstall_known_extensions'), "
            "current_setting('allow_community_extensions'), "
            "current_setting('lock_configuration')"
        ).rows
        assert settings == ((False, False, False, True),)
        with pytest.raises(duckdb.Error, match="locked"):
            engine.connection.execute("SET autoload_known_extensions = true")
    assert not (copy.parent / "other.duckdb").exists()


def test_the_session_is_closed_after_every_read(
    copies: Copies, copy: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A dropped engine's connection is also closed by reference counting, so each close is
    # recorded here rather than inferred from the file being free again.
    closed: list[AnalyticalEngine] = []
    close = AnalyticalEngine.close

    def recording(engine: AnalyticalEngine) -> None:
        closed.append(engine)
        close(engine)

    monkeypatch.setattr(AnalyticalEngine, "close", recording)
    reader, setting = _local(copy)
    _, rows = _read_rows(copies.older, COUNTS, reader, setting)
    assert len(rows) == 3 and len(closed) == 1
    _update_ledger(copy, "content_sha256", "f" * 64)
    before = file_sha256(copy)
    with pytest.raises(VerificationFailed):
        _read_rows(copies.older, COUNTS, reader, setting)
    assert len(closed) == 2 and closed[0] is not closed[1]
    assert file_sha256(copy) == before
    # Another configuration of an open database is refused in-process, so this proves the
    # reader's read-only session was closed.
    with writable(copy) as connection:
        assert connection.execute("SELECT count(*) FROM dpl_publications").fetchone() == (2,)


def test_read_rows_reads_only_its_provider_s_duckdb_locations(copies: Copies, copy: Path) -> None:
    placement, table = _serving(copies.older, COUNTS)
    reader, setting = _local(copy)
    with pytest.raises(ValueError, match="not location example-a"):
        reader.read_rows(setting, placement.locations[0], table)
    with pytest.raises(TypeError):
        reader.read_rows(setting, placement.locations[1], placement)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        analytical_reader("duckdb:example", {}, False)  # type: ignore[arg-type]


# MotherDuck, through a local stand-in ----------------------------------------------------------


@dataclass
class StandIn:
    """Every MotherDuck connection connectors' connector asked for, served by a local copy."""

    path: Path
    connects: list[tuple[str, dict[str, Any]]] = field(default_factory=list)


@pytest.fixture
def motherduck(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, copies: Copies) -> StandIn:
    """``duckdb.connect`` of an ``md:`` URI opens a local copy read-only, and never MotherDuck."""
    stand_in = StandIn(_copy(copies.published, tmp_path / "motherduck"))
    connect = duckdb.connect

    def connect_or_stand_in(database: Any = ":memory:", *args: Any, **kwargs: Any) -> Any:
        if str(database).startswith("md:"):
            stand_in.connects.append((str(database), dict(kwargs.get("config") or {})))
            return connect(str(stand_in.path), read_only=True)
        return connect(database, *args, **kwargs)

    monkeypatch.setattr(duckdb, "connect", connect_or_stand_in)
    return stand_in


def _motherduck() -> tuple[AnalyticalReader, TargetSetting]:
    setting = _setting("motherduck", "reader")
    return analytical_reader(setting, MOTHERDUCK_SETTINGS, False), setting


def test_motherduck_connects_in_saas_mode_with_the_token_only_in_the_configuration(
    copies: Copies, motherduck: StandIn, statements: Statements
) -> None:
    reader, setting = _motherduck()
    assert motherduck.connects == []  # nothing is opened when the reader is built
    for dataset in DATASETS:
        found = _read(copies.older, dataset, reader, setting)
        assert _sorted(found) == _canonical(copies.older, dataset)
    uri = f"md:{DATABASE}?saas_mode=true"
    assert [connected for connected, _ in motherduck.connects] == [uri, uri]
    for connected, config in motherduck.connects:
        assert config["motherduck_token"] == TOKEN_VALUE and TOKEN_VALUE not in connected
    assert statements.writes == [] and set(statements.types()) == {("SELECT",)}


def test_motherduck_errors_and_descriptions_never_show_the_token_or_database(
    copies: Copies, motherduck: StandIn
) -> None:
    _update_ledger(motherduck.path, "content_sha256", "f" * 64)
    reader, setting = _motherduck()
    with pytest.raises(VerificationFailed, match="records another content hash") as raised:
        _read_rows(copies.older, COUNTS, reader, setting)
    _never_shown(raised.value)
    for shown in (repr(reader), str(reader.describe()), repr(setting)):
        assert TOKEN_VALUE not in shown


def test_through_the_client_motherduck_reads_under_remote_with_metadata_and_no_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, copies: Copies, motherduck: StandIn
) -> None:
    isolated_providers(monkeypatch)
    settings: Mapping[str, str] = {
        TARGETS_VARIABLE: f"{P1},{P2}",
        target_variable(P1): f"local:{copies.p1}",
        VARIABLE: "motherduck:reader",
        **MOTHERDUCK_SETTINGS,
    }

    def client(require_least_privilege: bool) -> DataClient:
        return DataClient(
            cache=CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"),
            archive=ArchiveLocation.local(copies.older.base.archive),
            require_least_privilege=require_least_privilege,
            router=Router(Targets(settings)),
        )

    version = copies.older.version
    result = client(False).load(COUNTS, version=version, policy="remote", provider=P2)
    (record,) = result.records
    described = record.describe()
    assert (described["provider_id"], described["role"], described["least_privilege"]) == (
        P2,
        "serving",
        False,
    )
    assert TOKEN_VALUE not in str(described) and DATABASE not in str(described)
    assert _sorted(result.value) == _canonical(copies.older, COUNTS)
    with pytest.raises(PolicyRefused, match="least privilege is required") as raised:
        client(True).load(COUNTS, version=version, policy="remote", provider=P2)
    _never_shown(raised.value)
    assert len(motherduck.connects) == 1


def test_a_failed_motherduck_connection_names_only_its_type(
    monkeypatch: pytest.MonkeyPatch, copies: Copies
) -> None:
    def unreachable(database: Any = ":memory:", *args: Any, **kwargs: Any) -> Any:
        raise duckdb.IOException(f"cannot reach {database} with {kwargs.get('config')}")

    monkeypatch.setattr(duckdb, "connect", unreachable)
    reader, setting = _motherduck()
    placement = copies.older.placements[COUNTS]
    with pytest.raises(ResolutionError, match=r"could not be read \(AnalyticalError\)") as raised:
        read_serving(placement, placement.locations[1], reader, setting, policy="remote")
    assert raised.value.policy == "remote"
    _never_shown(raised.value)
    assert isinstance(raised.value, AccessError)
