"""Federated queries (A10b): one SELECT over pinned datasets, in a locked-down local DuckDB.

The datasets are the two tables of the example catalogue ``support.curated_archive`` publishes
into a local archive directory; every query reads them through a :class:`DataClient`, under
``local`` unless a test names another policy. Every test runs inside the network guard with
nothing allowed.

Two layers are tested apart. The lock-down (ADR 0007): a connection opened exactly as
``client.analytics.query`` opens one refuses files, URLs, extensions, other databases and any
change to its configuration by itself, while a registered Arrow table stays queryable. The
statement check: what is not one permitted SELECT over the query's own datasets is refused
before any dataset is read or any statement run, with a message that never repeats the SQL or
a path. A recording stand-in for the ``duckdb`` module shows the order of every call on the
connection: the lock-down before any registration, the check before any execution, and the
connection closed whatever happened.
"""

from __future__ import annotations

import json
import math
import os
import pickle
import tempfile
import time
from collections.abc import Callable, Iterator
from dataclasses import FrozenInstanceError, dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from dataexcept import DependencyError
from support.curated_archive import (
    COUNTS,
    OBSERVATIONS,
    Published,
    Recorded,
    build_archive,
    record_archive,
)
from support.network_guard import NetworkGuard, network_guard

from data_platform_access import analytics as analytics_module
from data_platform_access.analytics import (
    ALIAS,
    DEFAULT_LIMITS,
    LOCKED_DOWN,
    REFUSED_FUNCTIONS,
    TABLE_FUNCTIONS,
    Analytics,
    DatasetRef,
    QueryLimits,
)
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import (
    AccessError,
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    QueryRefused,
    ResolutionError,
)
from data_platform_access.policy import Policy

JOIN = (
    "SELECT c.region, c.year, c.count, o.value FROM counts AS c "
    "JOIN observations AS o ON c.year = o.year ORDER BY c.region, c.year"
)
"""A join of the two example tables, and the rows it returns."""
JOINED = [
    {"region": "north", "year": 2020, "count": 3, "value": 1.5},
    {"region": "north", "year": 2021, "count": 5, "value": None},
    {"region": "south", "year": 2020, "count": 4, "value": 1.5},
]
SENTINEL = b"sentinel-bytes-that-no-query-may-read\n"
"""The content of a local file that every file-reading statement names; it is never read."""


# Fixtures ----------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Published:
    root = tmp_path_factory.mktemp("analytics")
    return build_archive(root / "work", root / "archive")


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> Recorded:
    return record_archive(monkeypatch)


@dataclass
class Recording:
    """Every call on every connection the stand-in ``duckdb`` module opened, in order."""

    calls: list[tuple[str, object]] = field(default_factory=list)
    connections: list[Any] = field(default_factory=list)
    """The real connections, to try once the query returned."""

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]

    def index(self, name: str, argument: object = None) -> int:
        for position, (called, given) in enumerate(self.calls):
            if called == name and (argument is None or given == argument):
                return position
        raise AssertionError(f"{name} was not called")


class RecordingConnection:
    """A DuckDB connection that records the name and first argument of every method call."""

    def __init__(self, connection: Any, recording: Recording) -> None:
        self._connection = connection
        self._recording = recording

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._connection, name)
        if not callable(attribute):
            return attribute

        def call(*args: Any, **kwargs: Any) -> Any:
            self._recording.calls.append((name, args[0] if args else None))
            return attribute(*args, **kwargs)

        return call


class RecordingDuckDB:
    """The ``duckdb`` module, except that ``connect`` records its connections' calls."""

    def __init__(self, recording: Recording) -> None:
        self._recording = recording

    def __getattr__(self, name: str) -> Any:
        return getattr(duckdb, name)

    def connect(self, database: str, config: dict[str, Any]) -> RecordingConnection:
        self._recording.calls.append(("connect", dict(config)))
        connection = duckdb.connect(database, config=config)
        self._recording.connections.append(connection)
        return RecordingConnection(connection, self._recording)


@pytest.fixture
def recording(monkeypatch: pytest.MonkeyPatch) -> Recording:
    state = Recording()
    monkeypatch.setattr(analytics_module, "_duckdb", lambda: RecordingDuckDB(state))
    return state


@pytest.fixture
def sentinel(tmp_path: Path) -> Path:
    """A local file whose access time is set back a day, so that a read would move it."""
    path = tmp_path / "sentinel" / "inputs.csv"
    path.parent.mkdir()
    path.write_bytes(SENTINEL)
    stat = path.stat()
    os.utime(path, ns=(stat.st_mtime_ns - 86_400 * 10**9, stat.st_mtime_ns))
    return path


@pytest.fixture
def locked() -> Iterator[Any]:
    """A connection opened exactly as a query opens one, with the default limits."""
    config = analytics_module._config(DEFAULT_LIMITS, "")
    connection = analytics_module._connector(duckdb, config)()
    yield connection
    connection.close()


def _client(
    root: Path, published: Published, *, policy: str = "local", **limits: int
) -> DataClient:
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated", **limits),
        archive=ArchiveLocation.local(published.archive),
        policy=policy,
    )


def _datasets(published: Published) -> dict[str, DatasetRef]:
    version = published.catalog_sha256
    return {
        "counts": DatasetRef(COUNTS, version),
        "observations": DatasetRef(OBSERVATIONS, version),
    }


def _parquet_reads(recorded: Recorded) -> list[str]:
    return [key for key in recorded.reads if key.startswith("parquet/")]


def _accessed(path: Path) -> int:
    return path.stat().st_atime_ns


def _never_quoted(error: BaseException, *texts: str) -> None:
    message = f"{error} {error!r}"
    for text in texts:
        assert text not in message, message


# ADR 0007: the assumption, and the lock-down by itself ----------------------------------------


def test_adr_0007_a_registered_arrow_table_stays_queryable_under_the_lock_down(
    locked: Any,
) -> None:
    settings = dict(
        locked.execute(
            "SELECT name, value FROM duckdb_settings() WHERE name IN "
            "('enable_external_access', 'lock_configuration')"
        ).fetchall()
    )
    assert settings == {"enable_external_access": "false", "lock_configuration": "true"}
    locked.register("inputs", pa.table({"x": [1, 2, 3]}))
    assert locked.execute('SELECT sum(x), count(*) FROM "inputs"').fetchall() == [(6, 3)]


def test_the_connection_is_opened_locked_down_before_anything_is_registered(
    tmp_path: Path, published: Published, recording: Recording
) -> None:
    limits = QueryLimits(memory_limit=64 * 1024 * 1024, threads=1, timeout_seconds=5)
    result = _client(tmp_path, published).analytics.query(
        JOIN, datasets=_datasets(published), limits=limits
    )
    assert result.value.to_pylist() == JOINED
    (_, config), *_ = recording.calls
    assert isinstance(config, dict)
    assert {name: config[name] for name in LOCKED_DOWN} == dict(LOCKED_DOWN)
    assert all(value is False for value in LOCKED_DOWN.values())
    assert set(LOCKED_DOWN) >= {
        "enable_external_access",
        "autoinstall_known_extensions",
        "autoload_known_extensions",
        "allow_community_extensions",
        "allow_unsigned_extensions",
    }
    assert config["memory_limit"] == f"{64 * 1024 * 1024}B"
    assert config["threads"] == 1
    assert config["max_temp_directory_size"] == "0B"
    assert config["temp_directory"] == ""
    # Opened with the settings, locked at once, the settings read back, then the statement
    # checked, and only then anything registered and the statement run.
    assert recording.calls[1] == ("execute", "SET lock_configuration = true")
    assert recording.calls[2][0] == "execute" and "duckdb_settings()" in str(recording.calls[2][1])
    first_register = recording.index("register")
    assert recording.index("extract_statements", JOIN) < first_register
    assert first_register < recording.index("sql", JOIN)
    assert recording.names()[-1] == "close" and recording.names().count("close") == 1
    assert recording.names().count("register") == 2


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT * FROM read_csv('{path}')",
        "SELECT * FROM read_csv_auto('{path}')",
        "SELECT * FROM read_parquet('{path}')",
        "SELECT * FROM read_json('{path}')",
        "SELECT * FROM read_text('{path}')",
        "SELECT * FROM read_blob('{path}')",
        "SELECT * FROM '{path}'",
        "SELECT * FROM glob('{directory}/*')",
        "SELECT * FROM parquet_metadata('{path}')",
        "SELECT * FROM sniff_csv('{path}')",
        "ATTACH '{directory}/other.duckdb' AS other",
        "COPY (SELECT 1) TO '{directory}/out.csv'",
        "EXPORT DATABASE '{directory}/export'",
        "IMPORT DATABASE '{directory}'",
        "WITH x AS (SELECT * FROM read_text('{path}')) SELECT * FROM x",
        "SELECT * FROM read_parquet('https://example.invalid/inputs.parquet')",
        "SELECT * FROM read_csv('s3://example-bucket/inputs.csv')",
        "INSTALL httpfs",
        "LOAD httpfs",
        "SELECT * FROM duckdb_extensions()",
    ],
)
def test_the_lock_down_alone_refuses_files_urls_and_extensions(
    locked: Any, sentinel: Path, statement: str
) -> None:
    directory = sentinel.parent
    before = _accessed(sentinel)
    sql = statement.format(path=sentinel.as_posix(), directory=directory.as_posix())
    with pytest.raises(duckdb.PermissionException):
        locked.execute(sql).fetchall()
    assert _accessed(sentinel) == before
    assert sorted(path.name for path in directory.iterdir()) == ["inputs.csv"]


@pytest.mark.parametrize(
    "statement",
    [
        "SET threads = 8",
        "RESET threads",
        "SET enable_external_access = true",
        "SET autoload_known_extensions = true",
        "SET lock_configuration = false",
        "SET temp_directory = 'elsewhere'",
        "SET memory_limit = '8GB'",
        "PRAGMA threads = 8",
        "CALL enable_profiling()",
    ],
)
def test_the_locked_configuration_cannot_be_changed_back(locked: Any, statement: str) -> None:
    query = "SELECT name, value FROM duckdb_settings() ORDER BY name"
    before = locked.execute(query).fetchall()
    with pytest.raises(duckdb.InvalidInputException, match="configuration has been locked"):
        locked.execute(statement).fetchall()
    assert locked.execute(query).fetchall() == before


def test_the_lock_down_holds_no_secret_and_no_environment_reader(locked: Any) -> None:
    assert locked.execute("SELECT * FROM duckdb_secrets()").fetchall() == []
    with pytest.raises(duckdb.CatalogException):
        locked.execute("SELECT getenv('HOME')").fetchall()


# The statement check: refused before anything is read or run --------------------------------


REFUSED = {
    "two statements": "SELECT * FROM counts; SELECT * FROM observations",
    "a select then a copy": "SELECT 1 FROM counts; COPY counts TO '{directory}/out.csv'",
    "no statement": "-- only a comment",
    "insert": "INSERT INTO counts VALUES ('east', 2022, 1)",
    "update": "UPDATE counts SET count = 0",
    "delete": "DELETE FROM counts",
    "create": "CREATE TABLE copied AS SELECT * FROM counts",
    "create view": "CREATE VIEW copied AS SELECT * FROM counts",
    "create macro": "CREATE MACRO leak() AS TABLE SELECT 1",
    "create secret": "CREATE SECRET example (TYPE s3, KEY_ID 'example', SECRET 'example')",
    "drop": "DROP VIEW counts",
    "alter": "ALTER VIEW counts RENAME TO renamed",
    "copy": "COPY counts TO '{directory}/out.csv'",
    "copy from": "COPY counts FROM '{path}'",
    "export": "EXPORT DATABASE '{directory}/export'",
    "import": "IMPORT DATABASE '{directory}'",
    "attach": "ATTACH '{directory}/other.duckdb' AS other",
    "attach memory": "ATTACH ':memory:' AS other",
    "detach": "DETACH other",
    "use": "USE other",
    "install": "INSTALL httpfs",
    "load": "LOAD httpfs",
    "set": "SET threads = 8",
    "reset": "RESET threads",
    "pragma": "PRAGMA database_list",
    "call": "CALL duckdb_settings()",
    "checkpoint": "CHECKPOINT",
    "vacuum": "VACUUM",
    "explain": "EXPLAIN SELECT * FROM counts",
    "prepare": "PREPARE leak AS SELECT * FROM counts",
    "transaction": "BEGIN TRANSACTION",
    "pivot": "PIVOT counts ON region USING sum(count)",
    "update extensions": "UPDATE EXTENSIONS",
    "set in a cte": "WITH x AS (SET threads = 8) SELECT 1",
    "insert in a cte": "WITH x AS (INSERT INTO counts VALUES ('east', 2022, 1) RETURNING *) "
    "SELECT * FROM x",
    "delete in a cte": "WITH x AS (DELETE FROM counts RETURNING *) SELECT * FROM x",
    "read_csv": "SELECT * FROM read_csv('{path}')",
    "read_parquet": "SELECT * FROM read_parquet('{path}')",
    "read_json": "SELECT * FROM read_json('{path}')",
    "read_text": "SELECT * FROM read_text('{path}')",
    "read_blob": "SELECT * FROM read_blob('{path}')",
    "replacement scan": "SELECT * FROM '{path}'",
    "replacement scan in a join": "SELECT * FROM counts JOIN '{path}' AS f ON true",
    "glob": "SELECT * FROM glob('{directory}/*')",
    "https": "SELECT * FROM read_parquet('https://example.invalid/inputs.parquet')",
    "s3": "SELECT * FROM 's3://example-bucket/inputs.parquet'",
    "file in a cte": "WITH x AS (SELECT * FROM read_text('{path}')) SELECT * FROM x",
    "file in a subquery": "SELECT (SELECT content FROM read_text('{path}')) FROM counts",
    "getenv": "SELECT getenv('HOME') FROM counts",
    "current_setting": "SELECT current_setting('temp_directory')",
    "current_setting in a where": "SELECT * FROM counts WHERE current_setting('threads') = '2'",
    "duckdb_settings": "SELECT * FROM duckdb_settings()",
    "duckdb_secrets": "SELECT * FROM duckdb_secrets()",
    "duckdb_extensions": "SELECT * FROM duckdb_extensions()",
    "pg_settings": "SELECT * FROM pg_settings",
    "information_schema": "SELECT * FROM information_schema.tables",
    "qualified alias": "SELECT * FROM main.counts",
    "temp-qualified alias": "SELECT * FROM temp.main.counts",
    "a cte shadowing the catalogue": "WITH a AS (SELECT name FROM pg_settings LIMIT 1), "
    "pg_settings AS (SELECT 'x' AS name) SELECT * FROM a",
    "an unknown relation": "SELECT * FROM missing",
    "show": "SHOW counts",
    "show tables": "SHOW TABLES",
    "describe": "DESCRIBE counts",
    "summarize": "SUMMARIZE counts",
    "query": "SELECT * FROM query('SELECT * FROM counts')",
    "query_table": "SELECT * FROM query_table('counts')",
    "histogram": "SELECT * FROM histogram(counts, count)",
    "arrow_scan": "SELECT * FROM arrow_scan(1, 2, 3)",
    "json_execute_serialized_sql": "SELECT * FROM json_execute_serialized_sql('{{}}')",
    "checkpoint function": "SELECT * FROM checkpoint()",
    "unparsable": "SELECT FROM WHERE",
}
"""Statements a query refuses, by name; ``{path}`` is the sentinel file, ``{directory}`` its
directory."""


@pytest.mark.parametrize("name", sorted(REFUSED))
def test_a_statement_other_than_one_permitted_select_is_refused_before_anything_is_read(
    tmp_path: Path,
    published: Published,
    recorded: Recorded,
    recording: Recording,
    sentinel: Path,
    name: str,
) -> None:
    directory = sentinel.parent
    sql = REFUSED[name].format(path=sentinel.as_posix(), directory=directory.as_posix())
    before = _accessed(sentinel)
    client = _client(tmp_path, published)
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(sql, datasets=_datasets(published))
    error = raised.value
    assert error.limit is None and error.policy == "local"
    assert "exactly one SELECT" in error.reason
    # The statement's type is named (VACUUM is both a type and a whole statement), never its text.
    if " " in sql:
        _never_quoted(error, sql)
    _never_quoted(error, sentinel.as_posix(), str(sentinel), directory.name, SENTINEL.decode())
    _never_quoted(error, "example.invalid", "example-bucket", "HOME", "pg_settings")
    # Nothing was read, registered or run; the connection was closed.
    assert recorded.reads == [] and recorded.stores == []
    assert not any(
        client.cache.path(EntryKind.PARQUET, published.parquet(d)).exists()
        for d in (COUNTS, OBSERVATIONS)
    )
    names = recording.names()
    assert "register" not in names and "sql" not in names
    assert names[-1] == "close" and names.count("close") == 1
    assert _accessed(sentinel) == before
    assert sorted(path.name for path in directory.iterdir()) == ["inputs.csv"]


def test_every_relation_of_duckdbs_catalogue_is_refused_by_name(
    tmp_path: Path, published: Published, locked: Any
) -> None:
    names = analytics_module._catalogue(locked)
    assert {"pg_settings", "duckdb_tables", "pragma_database_list", "tables"} <= names
    client = _client(tmp_path, published)
    for relation in sorted(names):
        with pytest.raises(QueryRefused, match="neither one of its datasets"):
            client.analytics.query(f'SELECT * FROM "{relation}"', datasets=_datasets(published))


def test_no_table_function_or_table_macro_but_the_allowed_ones_passes_the_check(
    locked: Any,
) -> None:
    rows = locked.execute(
        "SELECT DISTINCT function_name FROM duckdb_functions() "
        "WHERE function_type IN ('table', 'table_macro') ORDER BY function_name"
    ).fetchall()
    functions = {str(name) for (name,) in rows}
    assert functions >= TABLE_FUNCTIONS
    assert {"read_csv", "read_text", "glob", "query", "query_table", "histogram"} <= functions
    catalogue = analytics_module._catalogue(locked)
    aliases = frozenset({"counts"})
    for function in sorted(functions):
        ((serialised,),) = locked.execute(
            "SELECT json_serialize_sql(?)", [f'SELECT * FROM "{function}"()']
        ).fetchall()
        reason = analytics_module._check_tree(json.loads(serialised), aliases, catalogue)
        if function in TABLE_FUNCTIONS:
            assert reason is None, function
        else:
            assert reason is not None and "table function" in reason, function


def test_the_refused_scalar_functions_are_named_with_their_reason(
    tmp_path: Path, published: Published
) -> None:
    client = _client(tmp_path, published)
    for function, why in REFUSED_FUNCTIONS.items():
        with pytest.raises(QueryRefused) as raised:
            client.analytics.query(
                f"SELECT {function.upper()}('x') AS v FROM counts", datasets=_datasets(published)
            )
        assert f"it calls {function}, which {why}" in raised.value.reason


# Limits ------------------------------------------------------------------------------------------


def test_the_default_limits_are_conservative() -> None:
    assert QueryLimits() == DEFAULT_LIMITS
    assert QueryLimits() == QueryLimits(
        max_input_rows=2_000_000,
        max_input_bytes=256 * 1024 * 1024,
        max_result_rows=100_000,
        memory_limit=256 * 1024 * 1024,
        threads=2,
        max_temp_bytes=0,
        timeout_seconds=30.0,
    )
    with pytest.raises(FrozenInstanceError):
        DEFAULT_LIMITS.threads = 8  # type: ignore[misc]
    with pytest.raises(TypeError):
        QueryLimits(10)  # type: ignore[call-arg]


@pytest.mark.parametrize(
    ("name", "value", "error"),
    [
        ("max_input_rows", 0, ValueError),
        ("max_input_bytes", -1, ValueError),
        ("max_result_rows", 1.5, TypeError),
        ("memory_limit", True, TypeError),
        ("threads", 0, ValueError),
        ("threads", "2", TypeError),
        ("max_temp_bytes", -1, ValueError),
        ("max_temp_bytes", None, TypeError),
        ("timeout_seconds", 0, ValueError),
        ("timeout_seconds", -1.0, ValueError),
        ("timeout_seconds", math.inf, ValueError),
        ("timeout_seconds", math.nan, ValueError),
        ("timeout_seconds", True, TypeError),
        ("timeout_seconds", "30", TypeError),
    ],
)
def test_a_limit_that_is_not_a_positive_number_is_refused(
    name: str, value: object, error: type[Exception]
) -> None:
    with pytest.raises(error, match=name):
        QueryLimits(**{name: value})  # type: ignore[arg-type]


def test_the_input_rows_are_checked_from_the_pins_before_any_table_is_fetched(
    tmp_path: Path, published: Published, recorded: Recorded, recording: Recording
) -> None:
    client = _client(tmp_path, published)
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            JOIN, datasets=_datasets(published), limits=QueryLimits(max_input_rows=4)
        )
    assert raised.value.limit == "max_input_rows"
    assert "declare 5 rows, over max_input_rows (4)" in raised.value.reason
    _never_quoted(raised.value, JOIN)
    assert recorded.reads == [f"catalog/v2/{published.catalog_sha256}.json"]
    assert _parquet_reads(recorded) == []
    assert "register" not in recording.names() and recording.names()[-1] == "close"
    exact = client.analytics.query(
        JOIN, datasets=_datasets(published), limits=QueryLimits(max_input_rows=5)
    )
    assert exact.value.to_pylist() == JOINED


def test_the_input_bytes_are_checked_from_the_pins_before_any_table_is_fetched(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published)
    size = published.size(COUNTS) + published.size(OBSERVATIONS)
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            JOIN, datasets=_datasets(published), limits=QueryLimits(max_input_bytes=size - 1)
        )
    assert raised.value.limit == "max_input_bytes"
    assert f"declare {size} bytes" in raised.value.reason
    assert _parquet_reads(recorded) == []
    exact = client.analytics.query(
        JOIN, datasets=_datasets(published), limits=QueryLimits(max_input_bytes=size)
    )
    assert exact.value.num_rows == 3


def test_the_input_limits_are_checked_again_on_the_tables_read(
    tmp_path: Path, published: Published, monkeypatch: pytest.MonkeyPatch, recording: Recording
) -> None:
    """A table that holds more than its pin declares is refused before it is registered."""
    client = _client(tmp_path, published)
    load = DataClient.load

    def swollen(self: DataClient, dataset: str, **kwargs: Any) -> Any:
        result = load(self, dataset, **kwargs)
        table = result.value
        return type(result)(pa.concat_tables([table] * 10), result.metadata)

    monkeypatch.setattr(DataClient, "load", swollen)
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            JOIN, datasets=_datasets(published), limits=QueryLimits(max_input_rows=20)
        )
    assert raised.value.limit == "max_input_rows"
    assert "hold 50 rows" in raised.value.reason
    assert "register" not in recording.names() and recording.names()[-1] == "close"


def test_a_result_over_max_result_rows_is_refused_never_truncated(
    tmp_path: Path, published: Published, recording: Recording
) -> None:
    client = _client(tmp_path, published)
    cross = "SELECT * FROM counts AS a, counts AS b, counts AS c"
    assert (
        client.analytics.query(
            cross, datasets=_datasets(published), limits=QueryLimits(max_result_rows=27)
        ).value.num_rows
        == 27
    )
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            cross, datasets=_datasets(published), limits=QueryLimits(max_result_rows=26)
        )
    assert raised.value.limit == "max_result_rows"
    assert "more than max_result_rows (26)" in raised.value.reason
    assert recording.names()[-1] == "close"


def test_the_result_limit_holds_whatever_size_the_batches_come_in(
    tmp_path: Path, published: Published, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reader is asked for one row over the limit a batch, but the rule does not rest on it.

    The stand-in hands back batches of 13 rows, so that 26 rows arrive exactly on a batch
    boundary: one more row is still fetched, and a result over the limit is refused, never cut
    to the limit.
    """
    requested: list[int] = []
    sizes: list[int] = []

    class Reader:
        def __init__(self, reader: Any) -> None:
            self._reader = reader
            self.schema = reader.schema

        def read_next_batch(self) -> Any:
            batch = self._reader.read_next_batch()
            sizes.append(batch.num_rows)
            return batch

        def close(self) -> None:
            self._reader.close()

    class Relation:
        def __init__(self, relation: Any) -> None:
            self._relation = relation

        def __getattr__(self, name: str) -> Any:
            return getattr(self._relation, name)

        def to_arrow_reader(self, batch_size: int) -> Reader:
            requested.append(batch_size)
            return Reader(self._relation.to_arrow_reader(13))

    class Connection:
        def __init__(self, connection: Any) -> None:
            self._connection = connection

        def __getattr__(self, name: str) -> Any:
            return getattr(self._connection, name)

        def sql(self, query: str) -> Relation:
            return Relation(self._connection.sql(query))

    class Module:
        def __getattr__(self, name: str) -> Any:
            return getattr(duckdb, name)

        def connect(self, database: str, config: dict[str, Any]) -> Connection:
            return Connection(duckdb.connect(database, config=config))

    monkeypatch.setattr(analytics_module, "_duckdb", Module)
    client = _client(tmp_path, published)
    cross = "SELECT * FROM counts AS a, counts AS b, counts AS c"
    result = client.analytics.query(
        cross, datasets=_datasets(published), limits=QueryLimits(max_result_rows=27)
    )
    assert result.value.num_rows == 27
    assert requested == [28] and sizes == [13, 13, 1]
    requested.clear()
    sizes.clear()
    with pytest.raises(QueryRefused, match=r"more than max_result_rows \(26\)") as raised:
        client.analytics.query(
            cross, datasets=_datasets(published), limits=QueryLimits(max_result_rows=26)
        )
    assert raised.value.limit == "max_result_rows"
    assert requested == [27] and sizes == [13, 13, 1]


def test_a_huge_cross_join_stops_after_one_row_over_the_limit(
    tmp_path: Path, published: Published
) -> None:
    client = _client(tmp_path, published)
    started = time.monotonic()
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            "SELECT * FROM counts, range(100000000) AS r(i)",
            datasets=_datasets(published),
            limits=QueryLimits(max_result_rows=10),
        )
    assert raised.value.limit == "max_result_rows"
    assert "11 were fetched" in raised.value.reason
    assert time.monotonic() - started < 20


def test_a_query_over_the_time_limit_is_interrupted(
    tmp_path: Path, published: Published, recording: Recording
) -> None:
    client = _client(tmp_path, published)
    endless = (
        "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r) "
        "SELECT count(*) FROM r, counts"
    )
    started = time.monotonic()
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            endless,
            datasets=_datasets(published),
            limits=QueryLimits(timeout_seconds=0.5, memory_limit=1024 * 1024 * 1024),
        )
    assert raised.value.limit == "timeout_seconds"
    assert "longer than timeout_seconds (0.5)" in raised.value.reason
    _never_quoted(raised.value, endless)
    assert time.monotonic() - started < 20
    assert "interrupt" in recording.names()
    assert recording.names()[-1] == "close"


def test_a_query_over_the_memory_limit_is_refused_without_spilling(
    tmp_path: Path, published: Published
) -> None:
    client = _client(tmp_path, published)
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            "SELECT list(i) FROM range(20000000) AS r(i), counts WHERE counts.year = 2021",
            datasets=_datasets(published),
            limits=QueryLimits(memory_limit=32 * 1024 * 1024, threads=1),
        )
    assert raised.value.limit == "memory_limit"


def test_temporary_disk_is_private_bounded_and_removed(
    tmp_path: Path, published: Published, monkeypatch: pytest.MonkeyPatch, recording: Recording
) -> None:
    temporary = tmp_path / "temporary"
    temporary.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temporary))
    client = _client(tmp_path, published)
    limits = QueryLimits(memory_limit=32 * 1024 * 1024, threads=1, max_temp_bytes=4 * 1024 * 1024)
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(
            "SELECT i, count(*) FROM range(20000000) AS r(i) GROUP BY i ORDER BY 2 DESC LIMIT 1",
            datasets=_datasets(published),
            limits=limits,
        )
    assert raised.value.limit == "max_temp_bytes"
    (_, config), *_ = recording.calls
    assert isinstance(config, dict)
    assert config["max_temp_directory_size"] == f"{4 * 1024 * 1024}B"
    directory = Path(str(config["temp_directory"]))
    assert directory.parent == temporary and directory.name.startswith(
        "data-platform-access-query-"
    )
    assert list(temporary.iterdir()) == []
    result = client.analytics.query(JOIN, datasets=_datasets(published), limits=limits)
    assert result.value.to_pylist() == JOINED
    assert list(temporary.iterdir()) == []


# Order and closing -------------------------------------------------------------------------------


def test_hybrid_is_refused_never_replaced_and_nothing_is_opened(
    tmp_path: Path, published: Published, recorded: Recorded, recording: Recording
) -> None:
    client = _client(tmp_path, published)
    for policy in ("hybrid", Policy.HYBRID):
        with pytest.raises(PolicyNotSupported, match="refused rather than replaced") as raised:
            client.analytics.query(JOIN, datasets=_datasets(published), policy=policy)
        assert raised.value.policy == "hybrid"
    with pytest.raises(PolicyRefused, match="Unknown retrieval policy"):
        client.analytics.query(JOIN, datasets=_datasets(published), policy="Local")
    assert recording.calls == [] and recorded.reads == [] and recorded.stores == []


def test_a_dataset_named_by_several_aliases_is_read_once(
    tmp_path: Path, published: Published, recorded: Recorded, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _client(tmp_path, published)
    loads: list[tuple[str, tuple[str, ...]]] = []
    load = DataClient.load

    def counting(self: DataClient, dataset: str, **kwargs: Any) -> Any:
        loads.append((dataset, tuple(kwargs.get("columns", ()))))
        return load(self, dataset, **kwargs)

    monkeypatch.setattr(DataClient, "load", counting)
    version = published.catalog_sha256
    datasets = {
        "a": DatasetRef(COUNTS, version, columns=("region",)),
        "b": DatasetRef(COUNTS, version, columns=("count", "region")),
        "observations": DatasetRef(OBSERVATIONS, version),
    }
    result = client.analytics.query(
        "SELECT a.region, b.count FROM a JOIN b USING (region) ORDER BY 1, 2", datasets=datasets
    )
    assert loads == [(COUNTS, ("region", "count")), (OBSERVATIONS, ())]
    assert _parquet_reads(recorded) == [
        f"parquet/v1/{published.parquet(COUNTS)}.parquet",
        f"parquet/v1/{published.parquet(OBSERVATIONS)}.parquet",
    ]
    assert result.value.to_pylist() == [
        {"region": "north", "count": 3},
        {"region": "north", "count": 3},
        {"region": "north", "count": 5},
        {"region": "north", "count": 5},
        {"region": "south", "count": 4},
    ]
    a, b, observations = result.records
    assert a == b and a.dataset_id == COUNTS and observations.dataset_id == OBSERVATIONS
    with pytest.raises(QueryRefused, match="Binder"):
        client.analytics.query("SELECT count FROM a", datasets=datasets)


@pytest.mark.parametrize(
    "failure",
    ["refused statement", "input limit", "missing table", "binder", "result limit", "timeout"],
)
def test_the_connection_is_closed_whatever_failed(
    tmp_path: Path, published: Published, recording: Recording, failure: str
) -> None:
    client = _client(tmp_path, published)
    datasets = _datasets(published)
    calls: dict[str, Callable[[], object]] = {
        "refused statement": lambda: client.analytics.query("DROP VIEW counts", datasets=datasets),
        "input limit": lambda: client.analytics.query(
            JOIN, datasets=datasets, limits=QueryLimits(max_input_bytes=1)
        ),
        "missing table": lambda: client.analytics.query(
            JOIN, datasets={"counts": DatasetRef("example.missing", published.catalog_sha256)}
        ),
        "binder": lambda: client.analytics.query("SELECT nothing FROM counts", datasets=datasets),
        "result limit": lambda: client.analytics.query(
            JOIN, datasets=datasets, limits=QueryLimits(max_result_rows=1)
        ),
        "timeout": lambda: client.analytics.query(
            "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r) "
            "SELECT count(*) FROM r",
            datasets=datasets,
            limits=QueryLimits(timeout_seconds=0.3, memory_limit=1024 * 1024 * 1024),
        ),
    }
    with pytest.raises(AccessError):
        calls[failure]()
    names = recording.names()
    assert names[-1] == "close" and names.count("close") == 1
    (connection,) = recording.connections
    with pytest.raises(duckdb.ConnectionException):
        connection.execute("SELECT 1")


def test_a_driver_error_names_its_category_never_the_sql(
    tmp_path: Path, published: Published
) -> None:
    client = _client(tmp_path, published)
    sql = "SELECT secret_column_name FROM counts"
    with pytest.raises(QueryRefused) as raised:
        client.analytics.query(sql, datasets=_datasets(published))
    assert raised.value.limit is None
    assert "BinderException" in raised.value.reason
    _never_quoted(raised.value, sql, "secret_column_name")


# Results, metadata and policies -----------------------------------------------------------------


def test_local_joins_two_datasets_with_the_metadata_of_each_input_in_alias_order(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published)
    version = published.catalog_sha256
    datasets = {
        "observations": DatasetRef(OBSERVATIONS, version),
        "counts": DatasetRef(COUNTS, version),
    }
    first = client.analytics.query(JOIN, datasets=datasets)
    assert isinstance(first.value, pa.Table)
    assert first.value.to_pylist() == JOINED
    assert [record.dataset_id for record in first.records] == [OBSERVATIONS, COUNTS]
    for record, dataset in zip(first.records, (OBSERVATIONS, COUNTS), strict=True):
        assert record.describe() == {
            "schema_version": 1,
            "dataset_id": dataset,
            "catalog_sha256": version,
            "artifact_sha256": published.parquet(dataset),
            "size_bytes": published.size(dataset),
            "policy": "local",
            "provider_id": "local",
            "role": "canonical",
            "transport": "archive",
            "from_cache": False,
            "verified": True,
            "least_privilege": None,
        }
    again = client.analytics.query(JOIN, datasets=datasets)
    assert again.value.equals(first.value)
    assert all(record.transport == "cache" and record.from_cache for record in again.records)
    assert len(_parquet_reads(recorded)) == 2


@pytest.mark.parametrize("policy", ["canonical", "local"])
def test_the_query_reads_as_load_does_under_its_policy(
    tmp_path: Path, published: Published, policy: str
) -> None:
    client = _client(tmp_path, published, policy="canonical")
    result = client.analytics.query(JOIN, datasets=_datasets(published), policy=policy)
    loaded = _client(tmp_path / "load", published).load(
        COUNTS, version=published.catalog_sha256, policy=policy
    )
    assert result.value.to_pylist() == JOINED
    assert {record.policy for record in result.records} == {Policy(policy)}
    assert result.records[0].describe() == loaded.records[0].describe()


def test_the_clients_policy_applies_when_the_query_names_none(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published, policy="offline")
    with pytest.raises(NotInCache) as raised:
        client.analytics.query(JOIN, datasets=_datasets(published))
    assert raised.value.policy == "offline" and recorded.stores == []
    _client(tmp_path, published).analytics.query(JOIN, datasets=_datasets(published))
    result = client.analytics.query(JOIN, datasets=_datasets(published))
    assert result.value.to_pylist() == JOINED
    assert {(record.policy, record.transport) for record in result.records} == {
        (Policy.OFFLINE, "cache")
    }


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT count(*) AS n FROM counts", [{"n": 3}]),
        (
            "FROM counts SELECT region WHERE count > 3 ORDER BY region",
            [{"region": "north"}, {"region": "south"}],
        ),
        (
            "WITH totals AS (SELECT year, sum(count) AS total FROM counts GROUP BY year) "
            "SELECT * FROM totals ORDER BY year",
            [{"year": 2020, "total": 7}, {"year": 2021, "total": 5}],
        ),
        (
            "WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 3) "
            "SELECT i FROM r ORDER BY i",
            [{"i": 1}, {"i": 2}, {"i": 3}],
        ),
        (
            "SELECT year FROM counts UNION SELECT year FROM observations ORDER BY year",
            [{"year": 2020}, {"year": 2021}],
        ),
        (
            "SELECT region, rank() OVER (ORDER BY count DESC) AS r FROM counts ORDER BY r",
            [{"region": "north", "r": 1}, {"region": "south", "r": 2}, {"region": "north", "r": 3}],
        ),
        (
            "SELECT * FROM counts WHERE year IN (SELECT year FROM observations WHERE value > 1) "
            "ORDER BY region",
            [
                {"region": "north", "year": 2020, "count": 3},
                {"region": "south", "year": 2020, "count": 4},
            ],
        ),
        ("SELECT x FROM (VALUES (1), (2)) AS v(x) ORDER BY x", [{"x": 1}, {"x": 2}]),
        ("SELECT range AS i FROM range(2)", [{"i": 0}, {"i": 1}]),
        ("SELECT unnest([1, 2]) AS i", [{"i": 1}, {"i": 2}]),
        ('SELECT count(*) AS n FROM "counts" AS "select"', [{"n": 3}]),
        ("SELECT 'md: motherduck' AS text", [{"text": "md: motherduck"}]),
        ("SELECT * FROM counts WHERE false", []),
    ],
)
def test_permitted_selects_run(
    tmp_path: Path, published: Published, sql: str, expected: list[dict[str, object]]
) -> None:
    result = _client(tmp_path, published).analytics.query(sql, datasets=_datasets(published))
    assert result.value.to_pylist() == expected


def test_an_empty_result_keeps_its_schema(tmp_path: Path, published: Published) -> None:
    result = _client(tmp_path, published).analytics.query(
        "SELECT region, count FROM counts WHERE false", datasets=_datasets(published)
    )
    assert result.value.num_rows == 0
    assert result.value.schema.names == ["region", "count"]


def test_each_alias_sees_only_its_columns_and_an_alias_may_be_a_keyword(
    tmp_path: Path, published: Published
) -> None:
    version = published.catalog_sha256
    datasets = {"group": DatasetRef(COUNTS, version, columns=("count", "region"))}
    result = _client(tmp_path, published).analytics.query(
        'SELECT * FROM "group" ORDER BY count', datasets=datasets
    )
    assert result.value.schema.names == ["count", "region"]
    assert result.value.to_pylist()[0] == {"count": 3, "region": "north"}


# Arguments ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "alias", ["Counts", "1counts", "counts-a", "counts a", "", "a" * 64, "c\u00f6unts", '"x"']
)
def test_an_alias_is_a_lowercase_identifier(
    tmp_path: Path, published: Published, recording: Recording, alias: str
) -> None:
    assert ALIAS.fullmatch(alias) is None
    with pytest.raises(ValueError, match="lowercase SQL identifier"):
        _client(tmp_path, published).analytics.query(
            "SELECT 1", datasets={alias: DatasetRef(COUNTS, published.catalog_sha256)}
        )
    assert recording.calls == []


def test_the_arguments_are_checked_before_anything_is_opened(
    tmp_path: Path, published: Published, recording: Recording, recorded: Recorded
) -> None:
    client = _client(tmp_path, published)
    ref = DatasetRef(COUNTS, published.catalog_sha256)
    assert ALIAS.fullmatch("_" + "a" * 62)
    calls: list[tuple[type[Exception], Callable[[], object]]] = [
        (TypeError, lambda: client.analytics.query(b"SELECT 1", datasets={"a": ref})),  # type: ignore[arg-type]
        (TypeError, lambda: client.analytics.query("SELECT 1", datasets={})),
        (TypeError, lambda: client.analytics.query("SELECT 1", datasets=[("a", ref)])),  # type: ignore[arg-type]
        (TypeError, lambda: client.analytics.query("SELECT 1", datasets={"a": COUNTS})),  # type: ignore[dict-item]
        (TypeError, lambda: client.analytics.query("SELECT 1", datasets={"a": ref}, limits={})),  # type: ignore[arg-type]
        (TypeError, lambda: client.analytics.query("SELECT 1", datasets={"a": ref}, policy=1)),  # type: ignore[arg-type]
    ]
    for error, call in calls:
        with pytest.raises(error):
            call()
    assert recording.calls == [] and recorded.reads == []
    with pytest.raises(TypeError):
        Analytics(object())  # type: ignore[arg-type]
    assert client.analytics.client is client


def test_a_dataset_ref_is_frozen_and_checks_its_fields() -> None:
    ref = DatasetRef("example.counts", "a" * 64, ["region"])
    assert ref.columns == ("region",) and ref.provider is None
    assert ref.key == ("example.counts", "a" * 64, None)
    with pytest.raises(FrozenInstanceError):
        ref.version = "b" * 64  # type: ignore[misc]
    refused: list[Callable[[], object]] = [
        lambda: DatasetRef("", "a" * 64),
        lambda: DatasetRef("example.counts", ""),
        lambda: DatasetRef("example.counts", "a" * 64, "region"),
        lambda: DatasetRef("example.counts", "a" * 64, provider=""),
    ]
    for bad in refused:
        with pytest.raises((TypeError, ValueError)):
            bad()


@pytest.mark.parametrize(
    ("ref", "error", "match"),
    [
        (DatasetRef("example.counts", "latest"), ResolutionError, "full lowercase SHA-256"),
        (DatasetRef("Example", "a" * 64), ResolutionError, "dataset is named by its ID"),
        (None, ResolutionError, "has no column"),
        (None, ValueError, "only under the remote policy"),
    ],
)
def test_a_bad_pin_is_refused_before_any_table_is_fetched(
    tmp_path: Path,
    published: Published,
    recorded: Recorded,
    ref: DatasetRef | None,
    error: type[Exception],
    match: str,
) -> None:
    version = published.catalog_sha256
    if ref is None:
        ref = (
            DatasetRef(COUNTS, version, columns=("missing",))
            if error is ResolutionError
            else DatasetRef(COUNTS, version, provider="example-a")
        )
    with pytest.raises(error, match=match):
        _client(tmp_path, published).analytics.query(
            "SELECT * FROM counts", datasets={"counts": ref}
        )
    assert _parquet_reads(recorded) == []


def test_without_the_duckdb_extra_the_query_names_it_and_reads_nothing(
    tmp_path: Path, published: Published, recorded: Recorded, monkeypatch: pytest.MonkeyPatch
) -> None:
    def missing(name: str) -> object:
        raise ImportError(f"No module named {name!r}")

    monkeypatch.setattr(analytics_module, "import_module", missing)
    with pytest.raises(DependencyError) as raised:
        _client(tmp_path, published).analytics.query(JOIN, datasets=_datasets(published))
    assert "data-platform-access[duckdb]" in str(raised.value)
    assert recorded.reads == [] and recorded.stores == []


def test_query_refused_names_its_limit_and_pickles() -> None:
    error = QueryRefused("Over the limit.", limit="max_result_rows", policy=Policy.LOCAL)
    assert isinstance(error, AccessError) and error.limit == "max_result_rows"
    copy = pickle.loads(pickle.dumps(error))
    assert type(copy) is QueryRefused and copy.limit == "max_result_rows"
    assert str(copy) == str(error) and copy.policy == "local"
    assert QueryRefused("Refused.").limit is None
