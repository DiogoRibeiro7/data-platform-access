"""An in-memory MySQL-protocol database, a PyMySQL stand-in for it, and copies published into it.

:class:`FakeMySQL` holds tables, users and their privileges in memory and answers exactly the
statements data-platform-connectors' ``MySQLClient`` and MySQL publication issue: the ledger's
and a table's ``CREATE TABLE``, ``INSERT`` (one row or ``executemany``), the
``information_schema`` lookups of ``table_exists`` and ``columns``, and a ``SELECT`` of named
columns with equality conditions. Anything else is a server error, as is any statement but a
``SELECT`` by a user without write privileges. Every statement is recorded, with its user and
parameters, and so is every connection's ``begin``, ``commit`` and ``rollback``: a test reads
exactly what reached the server.

:func:`install_pymysql` puts a module named ``pymysql`` in ``sys.modules`` whose ``connect``
opens a connection to a :class:`FakeMySQL` as the user it names, after checking the password,
and records its other arguments (never the password). Connectors' ``pymysql_connector``
imports it as it would the real driver, so a test runs the reader's whole path (connectors'
settings, connector, read-only client and verifier) without a socket.

:func:`publish_copy` publishes one table of a published curated archive into a
:class:`FakeMySQL` with connectors' own ``publish``: a writer ``MySQLClient`` behind
``MySQLSink``, and a read-only reader client behind ``MySQLVerifier``, as a publication job
runs them. :func:`place_copies` lists every table of the archive at a canonical location and
in the server (engine ``mysql``, with a content receipt) in a placement catalogue, and
:func:`target_settings` is the environment that reads it: the canonical location's directory
and the server's ``tidb:reader`` target with its reader settings. Hosts, users, databases and
passwords are examples.
"""

from __future__ import annotations

import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType

import pytest
from data_platform_connectors.relational.mysql.client import MySQLClient, Row
from data_platform_connectors.relational.mysql.publication import (
    LEDGER,
    MySQLSink,
    MySQLVerifier,
    PublicationPlan,
    Receipt,
    publish,
)
from data_platform_core.tables import SourceTable
from data_platform_lakehouse.archive.source import source_from_catalog

from data_platform_access.placements import TablePlacement
from data_platform_access.relational import ENGINE, FORMAT, READER_ROLE, TARGET_KIND
from data_platform_access.targets import TARGETS_VARIABLE, target_variable
from support.curated_archive import DATASETS, Published
from support.placed_archive import location, publish_placements, rows_location, table_content

HOST = "db.example.invalid"
"""The example host of every reader target: never resolved, and never in a message."""
DATABASE = "example_serving"
WRITER = "example_writer"
READER = "example_reader"
ADMIN = "example_admin"
PASSWORDS = {
    WRITER: "example-writer-password",
    READER: "example-reader-password",
    ADMIN: "example-admin-password",
}
"""The example users of the fake server and their passwords."""
SECRETS = (HOST, DATABASE, WRITER, READER, ADMIN, *PASSWORDS.values())
"""What no message, ``repr`` or error may show."""


def reader_settings(**changes: str | None) -> dict[str, str]:
    """The environment of connectors' TiDB reader role for the fake server; ``None`` removes."""
    settings: dict[str, str | None] = {
        "TIDB_HOST": HOST,
        "TIDB_DATABASE": DATABASE,
        "TIDB_READER_USER": READER,
        "TIDB_READER_PASSWORD": PASSWORDS[READER],
        "TIDB_WRITER_USER": WRITER,
        **changes,
    }
    return {name: value for name, value in settings.items() if value is not None}


class FakeServerError(Exception):
    """A server error as PyMySQL raises one: ``args`` are the error number and a message."""


@dataclass(frozen=True)
class Statement:
    """One statement that reached the server."""

    user: str
    sql: str
    params: tuple[object, ...] | None
    many: bool = False


@dataclass
class FakeTable:
    columns: list[tuple[str, str]]
    """``(name, COLUMN_TYPE)``, as ``information_schema.COLUMNS`` reports them."""
    rows: list[tuple[object, ...]] = field(default_factory=list)


_CREATE = re.compile(r"CREATE TABLE (IF NOT EXISTS )?`(\w+)` \(\n(.*)\n\)", re.DOTALL)
_COLUMN = re.compile(r"`(\w+)` (.+?)( NOT NULL)?")
_SELECT = re.compile(
    r"SELECT (`\w+`(?:, `\w+`)*) FROM `(\w+)`(?: WHERE (`\w+` = %s(?: AND `\w+` = %s)*))?"
)
_INSERT = re.compile(r"INSERT INTO `(\w+)` \((`\w+`(?:, `\w+`)*)\) VALUES \(%s(?:, %s)*\)")
_NAMES = re.compile(r"`(\w+)`")
COUNT_TABLES = (
    "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
    "AND TABLE_NAME = %s"
)
COLUMNS = (
    "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS "
    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION"
)
"""The ``information_schema`` statements of connectors' ``table_exists`` and ``columns``."""


def _column_type(kind: str) -> str:
    """The ``COLUMN_TYPE`` MySQL 8 reports for a type in a ``CREATE TABLE``."""
    lowered = kind.strip().lower()
    return "tinyint(1)" if lowered in {"boolean", "bool"} else lowered


class FakeMySQL:
    """One in-memory database: its tables, its users, and every statement that reached it."""

    def __init__(
        self,
        users: Mapping[str, str] = PASSWORDS,
        *,
        writers: frozenset[str] = frozenset({WRITER, ADMIN}),
    ) -> None:
        self.users = dict(users)
        self.writers = set(writers)
        self.tables: dict[str, FakeTable] = {}
        self.statements: list[Statement] = []
        self.events: list[tuple[str, str]] = []
        """``(user, "begin" | "commit" | "rollback" | "connect" | "close")``, in order."""
        self.connected: list[dict[str, object]] = []
        """The arguments of every driver connection, without the password."""
        self.ledger_ignores_conditions = False
        """When set, a ledger ``SELECT`` returns every entry, whatever its conditions."""

    # Connections.

    def connection(self, user: str) -> FakeConnection:
        """A connection as ``user``, without a password check (the writer's connector)."""
        self.events.append((user, "connect"))
        return FakeConnection(self, user)

    def connector(self, user: str) -> Callable[[], FakeConnection]:
        return lambda: self.connection(user)

    # Inspection.

    def of(self, user: str) -> list[Statement]:
        """The statements ``user`` sent, in order."""
        return [item for item in self.statements if item.user == user]

    def named(self, prefix: str) -> str:
        """The one table whose name starts with ``prefix`` (connectors' ``<name>__<pin>``)."""
        (name,) = [name for name in self.tables if name.startswith(prefix)]
        return name

    def ledger_rows(self) -> list[tuple[object, ...]]:
        return self.tables[LEDGER].rows

    def set_ledger(self, index: int, column: str, value: object) -> None:
        """Change one column of one ledger entry."""
        table = self.tables[LEDGER]
        position = [name for name, _ in table.columns].index(column)
        row = list(table.rows[index])
        row[position] = value
        table.rows[index] = tuple(row)

    # Statements.

    def run(
        self, user: str, sql: str, params: Sequence[object] | None, *, many: bool = False
    ) -> tuple[list[Row], int]:
        """Answer one statement as ``user``: ``(rows, affected row count)``."""
        values = None if params is None else tuple(params)
        self.statements.append(Statement(user, sql, values, many))
        if not sql.startswith("SELECT ") and user not in self.writers:
            raise FakeServerError(1142, f"command denied to user '{user}'@'{HOST}'")
        if sql == COUNT_TABLES:
            assert values is not None
            return [(1 if values[0] in self.tables else 0,)], 1
        if sql == COLUMNS:
            assert values is not None
            table = self.tables.get(str(values[0]))
            return ([] if table is None else [tuple(column) for column in table.columns]), 1
        created = _CREATE.fullmatch(sql)
        if created is not None:
            return self._create(created), 0
        selected = _SELECT.fullmatch(sql)
        if selected is not None:
            return self._select(selected, values)
        inserted = _INSERT.fullmatch(sql)
        if inserted is not None and values is not None:
            return self._insert(inserted, values)
        raise FakeServerError(1064, f"You have an error in your SQL syntax near '{sql[:20]}'")

    def _create(self, match: re.Match[str]) -> list[Row]:
        exists, name, body = match.groups()
        if name in self.tables:
            if exists:
                return []
            raise FakeServerError(1050, f"Table '{name}' already exists")
        columns: list[tuple[str, str]] = []
        for item in body.split(",\n"):
            column = _COLUMN.fullmatch(item.strip())
            if column is not None and not item.strip().startswith(("PRIMARY", "UNIQUE")):
                columns.append((column.group(1), _column_type(column.group(2))))
        self.tables[name] = FakeTable(columns)
        return []

    def _table(self, name: str) -> FakeTable:
        table = self.tables.get(name)
        if table is None:
            raise FakeServerError(1146, f"Table '{DATABASE}.{name}' doesn't exist")
        return table

    def _select(
        self, match: re.Match[str], values: tuple[object, ...] | None
    ) -> tuple[list[Row], int]:
        names = _NAMES.findall(match.group(1))
        name = match.group(2)
        table = self._table(name)
        known = [column for column, _ in table.columns]
        conditions = _NAMES.findall(match.group(3) or "")
        if any(column not in known for column in (*names, *conditions)):
            raise FakeServerError(1054, "Unknown column in 'field list'")
        if len(conditions) != len(values or ()):
            raise FakeServerError(1064, "Wrong number of parameters")
        ignore = name == LEDGER and self.ledger_ignores_conditions
        rows = [
            tuple(row[known.index(column)] for column in names)
            for row in table.rows
            if ignore
            or all(
                row[known.index(column)] == value
                for column, value in zip(conditions, values or (), strict=True)
            )
        ]
        return list(rows), len(rows)

    def _insert(self, match: re.Match[str], values: tuple[object, ...]) -> tuple[list[Row], int]:
        table = self._table(match.group(1))
        names = _NAMES.findall(match.group(2))
        if names != [column for column, _ in table.columns] or len(values) != len(names):
            raise FakeServerError(1136, "Column count doesn't match value count")
        stored = tuple(
            int(value) if kind == "tinyint(1)" and isinstance(value, bool) else value
            for value, (_, kind) in zip(values, table.columns, strict=True)
        )
        table.rows.append(stored)
        return [], 1


class FakeCursor:
    """The PyMySQL cursor surface connectors' client uses, over a :class:`FakeMySQL`."""

    def __init__(self, server: FakeMySQL, user: str) -> None:
        self._server = server
        self._user = user
        self._rows: list[Row] = []
        self.rowcount = -1

    def execute(self, query: str, args: object = None) -> int:
        params = tuple(args) if isinstance(args, tuple | list) else None
        self._rows, self.rowcount = self._server.run(self._user, query, params)
        return self.rowcount

    def executemany(self, query: str, args: Sequence[Sequence[object]]) -> int | None:
        self._server.statements.append(Statement(self._user, query, None, True))
        count = 0
        for row in args:
            _, affected = self._server.run(self._user, query, row)
            self._server.statements.pop()
            count += affected
        self.rowcount = count
        return count

    def fetchall(self) -> Sequence[Row]:
        return tuple(self._rows)

    def close(self) -> None:
        return None


class FakeConnection:
    """The PyMySQL connection surface connectors' client uses, over a :class:`FakeMySQL`."""

    def __init__(self, server: FakeMySQL, user: str) -> None:
        self._server = server
        self.user = user
        self.closed = False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self._server, self.user)

    def begin(self) -> None:
        self._server.events.append((self.user, "begin"))

    def commit(self) -> None:
        self._server.events.append((self.user, "commit"))

    def rollback(self) -> None:
        self._server.events.append((self.user, "rollback"))

    def ping(self, reconnect: bool = False) -> object:
        if self.closed:
            raise FakeServerError(2006, "MySQL server has gone away")
        return None

    def close(self) -> None:
        self.closed = True
        self._server.events.append((self.user, "close"))


def install_pymysql(monkeypatch: pytest.MonkeyPatch, server: FakeMySQL) -> ModuleType:
    """Make ``import pymysql`` give a stand-in whose ``connect`` opens ``server``."""
    module = ModuleType("pymysql")
    module.__spec__ = ModuleSpec("pymysql", None)

    def connect(**kwargs: object) -> FakeConnection:
        user, password = kwargs.get("user"), kwargs.get("password")
        server.connected.append(
            {name: value for name, value in kwargs.items() if name != "password"}
        )
        if not isinstance(user, str) or server.users.get(user) != password:
            raise FakeServerError(1045, f"Access denied for user '{user}'@'{HOST}'")
        return server.connection(user)

    module.__dict__["connect"] = connect
    monkeypatch.setitem(sys.modules, "pymysql", module)
    return module


def source_of(base: Published, dataset: str) -> SourceTable:
    """The ``SourceTable`` a publication job reads from ``base``, by the lakehouse's own code."""
    source, _ = source_from_catalog(
        dataset,
        base.catalog_sha256,
        base.parquet(dataset),
        backend="cache",
        cache_root=base.archive,
    )
    return source


def publish_source(server: FakeMySQL, source: SourceTable) -> Receipt:
    """Publish ``source`` into ``server`` with connectors' own ``publish``; its receipt."""
    writer = MySQLClient(server.connector(WRITER))
    reader = MySQLClient(server.connector(READER), read_only=True)
    try:
        return publish(PublicationPlan.build(source), MySQLSink(writer), MySQLVerifier(reader))
    finally:
        writer.close()
        reader.close()


def publish_copy(server: FakeMySQL, base: Published, dataset: str) -> Receipt:
    """Publish ``dataset`` of ``base`` into ``server``, as a publication job does."""
    return publish_source(server, source_of(base, dataset))


def place_copies(base: Published, canonical: str, serving: str) -> str:
    """A placement catalogue over ``base``: each table's Parquet at ``canonical``, and a
    serving copy of its rows at ``serving`` (engine ``mysql``, format ``table``) whose receipt
    verified its content hash. Returns its identity."""
    tables = []
    for dataset in DATASETS:
        sha256, content = base.parquet(dataset), table_content(base, dataset)
        located = (
            location(canonical, sha256),
            rows_location(serving, content, engine=ENGINE, format=FORMAT),
        )
        tables.append(TablePlacement(dataset, sha256, located, content))
    return publish_placements(base, tables)


def target_settings(
    canonical: str, directory: Path, serving: str, **changes: str | None
) -> dict[str, str]:
    """``canonical`` a local directory and ``serving`` a ``tidb:reader`` target of the fake."""
    return {
        TARGETS_VARIABLE: f"{canonical},{serving}",
        target_variable(canonical): f"local:{directory}",
        target_variable(serving): f"{TARGET_KIND}:{READER_ROLE.value}",
        **reader_settings(**changes),
    }
