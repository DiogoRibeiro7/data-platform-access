"""Analytical serving copies, published by connectors' own MotherDuck publication into a file.

:func:`publish_copy` publishes the tables of a base that :func:`support.curated_archive.
build_archive` archived into a local DuckDB database file, exactly as a publisher would publish
them to MotherDuck: each table's ``SourceTable`` is read from the archive by the lakehouse's
``archive.source.source_from_catalog`` (``backend="cache"``), planned with connectors'
``TablePlan.build`` and published with connectors' ``publish``, which creates the
content-addressed table, reconciles it in a second session and records it in the ledger
(``dpl_publications``). As connectors' own tests do with an in-memory stand-in for MotherDuck
(``tests/test_analytical_motherduck_publication.py``), both sessions are cursors of one DuckDB
connection: here, to a file named after :data:`DATABASE`, so that its database is
:data:`DATABASE`, as ``md:example_db`` would be.

:func:`writable` opens a separate writable connection to change a copy in a test, and
:func:`record_statements` records every statement connectors' ``AnalyticalEngine`` runs, so
that a test can show which were issued, and that every one was a single ``SELECT``.

Every name is an example: no real database, token, host or account.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import pytest
from data_platform_connectors.analytical.engine import AnalyticalEngine, Policy, QueryResult
from data_platform_connectors.analytical.motherduck.publication import (
    Receipt,
    TablePlan,
    publish,
)
from data_platform_lakehouse.archive.source import source_from_catalog

from data_platform_access.placements import Location
from support.curated_archive import DATASETS, Published
from support.placed_archive import rows_location, table_content

DATABASE = "example_db"
"""The example database: the file's name, as MotherDuck's database would be the URI's."""
SCHEMA = "main"
ENGINE = "duckdb"
FORMAT = "table"
"""The engine and format of an analytical serving copy (``data_platform_access.analytical``)."""
TOKEN_VALUE = "example-token-header.example-token-claims.example-token-signature"
"""An example value of the shape connectors' MotherDuck settings check; it is no token."""
MOTHERDUCK_SETTINGS = {
    "MOTHERDUCK_TOKEN": TOKEN_VALUE,
    "MOTHERDUCK_DATABASE": DATABASE,
    "MOTHERDUCK_SCHEMA": SCHEMA,
}
"""Example MotherDuck settings, as ``resolve_motherduck`` reads them from the environment."""


def database_file(directory: Path) -> Path:
    """The example database file in ``directory``."""
    return directory / f"{DATABASE}.duckdb"


def plan(base: Published, dataset: str) -> TablePlan:
    """The MotherDuck publication plan of ``dataset``, from its archived Parquet."""
    source, _ = source_from_catalog(
        dataset,
        base.catalog_sha256,
        base.parquet(dataset),
        backend="cache",
        cache_root=base.archive,
    )
    return TablePlan.build(source, DATABASE, SCHEMA)


def _clock(minute: int) -> Callable[[], str]:
    ticks = iter(range(60))
    return lambda: f"2026-12-07T10:{minute:02d}:{next(ticks):02d}+00:00"


def publish_copy(
    base: Published, path: Path, datasets: Iterable[str] = DATASETS, *, minute: int = 0
) -> dict[str, Receipt]:
    """Publish ``datasets`` of ``base`` into the database file ``path`` with connectors' code.

    The file is created if it does not exist, and closed when every table is published; the
    ledger's ``accepted_at`` times are in minute ``minute`` of an example hour.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    database = duckdb.connect(str(path))
    receipts: dict[str, Receipt] = {}
    try:
        for dataset in datasets:
            writer = AnalyticalEngine(Policy.HYBRID, database.cursor)
            reader = AnalyticalEngine(Policy.REMOTE, database.cursor)
            try:
                receipts[dataset] = publish(
                    plan(base, dataset), writer, reader, clock=_clock(minute)
                )
            finally:
                writer.close()
                reader.close()
    finally:
        database.close()
    return receipts


@contextmanager
def writable(path: Path) -> Iterator[Any]:
    """A separate writable connection to the database file ``path``, closed afterwards."""
    connection = duckdb.connect(str(path))
    try:
        yield connection
    finally:
        connection.close()


def qualified(table: str) -> str:
    """A table of the example database's schema, quoted."""
    return f'"{DATABASE}"."{SCHEMA}"."{table}"'


def copy_location(provider_id: str, base: Published, dataset: str) -> Location:
    """A serving copy of ``dataset`` at ``provider_id`` in DuckDB, whose receipt verified it."""
    return rows_location(provider_id, table_content(base, dataset), engine=ENGINE, format=FORMAT)


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass
class Statements:
    """Every statement connectors' ``AnalyticalEngine`` ran or was asked to run, in order."""

    queries: list[str] = field(default_factory=list)
    """Every statement run by ``query`` (and so ``scalar``, ``columns``, ``table_exists``)."""
    writes: list[str] = field(default_factory=list)
    """Every statement given to ``execute``, ``arrow``, ``stream`` or ``register``."""

    def reading(self, table: str) -> list[str]:
        """The statements that read the table ``table`` (named in their text)."""
        return [sql for sql in self.queries if f'"{table}"' in sql]

    def types(self) -> list[tuple[str, ...]]:
        """The statement types DuckDB's parser finds in each statement run."""
        return [
            tuple(item.type.name for item in duckdb.extract_statements(sql)) for sql in self.queries
        ]


def record_statements(monkeypatch: pytest.MonkeyPatch) -> Statements:
    """Record every statement connectors' ``AnalyticalEngine`` runs, from now on."""
    statements = Statements()
    run = AnalyticalEngine._run

    def recording_run(
        self: AnalyticalEngine, sql: str, parameters: Sequence[object], operation: str
    ) -> QueryResult:
        statements.queries.append(sql)
        return run(self, sql, parameters, operation)

    def refuse(name: str) -> Callable[..., Any]:
        original = getattr(AnalyticalEngine, name)

        def recording(self: AnalyticalEngine, sql: Any, *args: Any, **kwargs: Any) -> Any:
            statements.writes.append(f"{name}: {sql}")
            return original(self, sql, *args, **kwargs)

        return recording

    monkeypatch.setattr(AnalyticalEngine, "_run", recording_run)
    for name in ("execute", "arrow", "stream", "register"):
        monkeypatch.setattr(AnalyticalEngine, name, refuse(name))
    return statements
