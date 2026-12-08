"""The relational reader (A8) and ``DataClient.relational.select``, against an in-memory server.

Each table of an example curated archive is published with connectors' own ``publish`` into a
:class:`~support.fake_mysql.FakeMySQL`, and read back through a PyMySQL stand-in, so the reader
runs connectors' ``resolve_tidb``, ``pymysql_connector``, read-only ``MySQLClient`` and
``MySQLVerifier`` unchanged. A placement catalogue lists every table at P1 (canonical, its
Parquet in a local directory) and at P2 (the copy in the server, engine ``mysql``, with a
content receipt). Every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

import datetime
import importlib.metadata
import os
import ssl
import subprocess
import sys
import tomllib
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from data_platform_connectors.relational.mysql.client import (
    MySQLClient,
    MySQLError,
    ReadOnlyViolation,
    Timeouts,
    is_read_only_statement,
)
from data_platform_connectors.relational.mysql.publication import (
    LEDGER,
    PublicationPlan,
)
from data_platform_core.config.providers import Capability
from data_platform_core.tables import SourceTable
from support.curated_archive import COUNTS, DATASETS, OBSERVATIONS, Published, build_archive
from support.fake_mysql import (
    COLUMNS,
    COUNT_TABLES,
    PASSWORDS,
    READER,
    SECRETS,
    WRITER,
    FakeMySQL,
    install_pymysql,
    place_copies,
    publish_copy,
    publish_source,
    reader_settings,
    source_of,
    target_settings,
)
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    P1,
    P2,
    Opened,
    artifact_key,
    isolated_providers,
    record_locations,
    rows_location,
)

from data_platform_access import relational
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.content import ExpectedContent, verify_rows
from data_platform_access.errors import (
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.relational import (
    ENGINE,
    FORMAT,
    MySQLTableReader,
    expected_families,
    ordered,
    tidb_reader,
)
from data_platform_access.result import Retrieved
from data_platform_access.router import Health, Router
from data_platform_access.serving import ARROW_TYPES, MAX_SERVING_ROWS, ServingTable
from data_platform_access.targets import (
    TargetError,
    TargetRefused,
    Targets,
    TargetSetting,
    reader_for,
    target_variable,
)

REPOSITORY = Path(__file__).resolve().parents[1]
_LEDGER_SELECT_START = "SELECT `dataset_id`, `parquet_sha256`, `catalog_sha256`"


@dataclass(frozen=True)
class Placed:
    base: Published
    version: str
    """Every table at P1 (canonical Parquet) and P2 (rows in the server, content receipt)."""
    p1: Path


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Placed:
    root = tmp_path_factory.mktemp("relational")
    base = build_archive(root / "work", root / "archive")
    p1 = root / "providers" / P1
    for dataset in DATASETS:
        target = p1 / artifact_key(base.parquet(dataset))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((base.archive / artifact_key(base.parquet(dataset))).read_bytes())
    return Placed(base, place_copies(base, P1, P2), p1)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def server(placed: Placed, monkeypatch: pytest.MonkeyPatch) -> FakeMySQL:
    """Every table published into a fresh server, which the PyMySQL stand-in opens."""
    isolated_providers(monkeypatch)
    fake = FakeMySQL()
    for dataset in DATASETS:
        assert publish_copy(fake, placed.base, dataset).status == "published"
    fake.statements.clear()
    fake.events.clear()
    install_pymysql(monkeypatch, fake)
    return fake


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> Opened:
    return record_locations(monkeypatch)


def _client(
    root: Path,
    placed: Placed,
    *,
    health: Mapping[str, Health] | None = None,
    **changes: str | None,
) -> DataClient:
    settings = target_settings(P1, placed.p1, P2, **changes)
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(placed.base.archive),
        router=Router(Targets(settings), health=dict(health or {})),
    )


def _setting(kind: str = "tidb", argument: str = "reader") -> TargetSetting:
    return TargetSetting(P2, target_variable(P2), kind, argument)


def _never_shown(error: BaseException) -> None:
    text = f"{error} {error!r} {getattr(error, 'settings', '')}"
    cause = error.__cause__
    if cause is not None:
        text += f" {cause} {cause!r}"
    for secret in SECRETS:
        assert secret not in text, text


def _canonical(placed: Placed, dataset: str) -> pa.Table:
    """The table read straight from its canonical Parquet file."""
    return pq.read_table(placed.base.archive / artifact_key(placed.base.parquet(dataset)))


def _same(found: pa.Table, expected: pa.Table) -> None:
    assert found.schema.names == expected.schema.names
    assert found.schema.types == expected.schema.types
    assert found.to_pydict() == expected.to_pydict()


def _remote(
    client: DataClient, placed: Placed, dataset: str = COUNTS, **kwargs: Any
) -> Retrieved[Any]:
    return client.relational.select(
        dataset, version=placed.version, policy="remote", provider=P2, **kwargs
    )


def _reads(server: FakeMySQL) -> list[str]:
    """The statements the reader sent: the ledger, the types and the table read."""
    return [item.sql for item in server.of(READER)]


# Registration ---------------------------------------------------------------------------------


def test_the_reader_of_mysql_tables_is_registered_with_the_relational_capability() -> None:
    spec = reader_for(ENGINE, FORMAT)
    assert spec is not None
    assert spec.factory is tidb_reader
    assert spec.capability is Capability.RELATIONAL_SQL
    assert (ENGINE, FORMAT) == ("mysql", "table")


def test_the_driver_is_the_mysql_extra_with_connectors_constraint() -> None:
    project = tomllib.loads((REPOSITORY / "pyproject.toml").read_text(encoding="utf-8"))
    poetry = project["tool"]["poetry"]
    assert poetry["dependencies"]["pymysql"] == {"version": ">=1.1,<2.0", "optional": True}
    assert poetry["extras"]["mysql"] == ["pymysql"]
    assert relational.EXTRA == "mysql" and relational.DRIVER == "pymysql"
    # Connectors' own mysql extra installs the same driver with the same constraint.
    requires = importlib.metadata.requires("data-platform-connectors") or []
    assert 'pymysql (>=1.1,<2.0) ; extra == "mysql"' in requires


def test_importing_the_client_registers_the_reader_and_imports_no_driver() -> None:
    script = (
        "import sys\n"
        "import data_platform_access\n"
        "assert 'data_platform_access.relational' not in sys.modules\n"
        "import data_platform_access.client\n"
        "from data_platform_access.targets import reader_for\n"
        "assert reader_for('mysql', 'table') is not None\n"
        "assert 'pymysql' not in sys.modules, 'a driver was imported'\n"
    )
    environment = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    completed = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, env=environment
    )
    assert completed.returncode == 0, completed.stderr


# Targets: the reader role only, from the environment only --------------------------------------


@pytest.mark.parametrize("role", ["writer", "admin"])
@pytest.mark.parametrize("required", [False, True])
def test_the_writer_and_admin_roles_are_refused_as_a_target(
    server: FakeMySQL, role: str, required: bool
) -> None:
    with pytest.raises(TargetRefused, match="names a TiDB role that can write") as raised:
        tidb_reader(_setting(argument=role), reader_settings(), required)
    assert raised.value.settings == (target_variable(P2),)
    assert server.connected == []


@pytest.mark.parametrize("role", ["writer", "admin"])
def test_a_writing_role_is_refused_through_the_client_before_anything_is_requested(
    tmp_path: Path, placed: Placed, server: FakeMySQL, role: str
) -> None:
    settings = target_settings(P1, placed.p1, P2)
    settings[target_variable(P2)] = f"tidb:{role}"
    client = DataClient(
        cache=CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"),
        archive=ArchiveLocation.local(placed.base.archive),
        router=Router(Targets(settings), health={P2: Health.HEALTHY}),
    )
    for policy, provider in (("remote", P2), ("preferred", None)):
        with pytest.raises(PolicyRefused, match=r"can write.*Nothing was requested") as raised:
            client.relational.select(
                COUNTS, version=placed.version, policy=policy, provider=provider
            )
        assert raised.value.policy == policy
        _never_shown(raised.value)
    assert server.connected == [] and server.statements == []


@pytest.mark.parametrize(
    ("kind", "argument"),
    [
        ("mysql", "reader"),
        ("local", "reader"),
        ("tidb", "Reader"),
        ("tidb", "reader:EXAMPLE_"),
        ("tidb", "readers"),
        ("tidb", "root"),
    ],
)
def test_other_kinds_and_arguments_are_refused(server: FakeMySQL, kind: str, argument: str) -> None:
    with pytest.raises(TargetError) as raised:
        tidb_reader(_setting(kind, argument), reader_settings(), False)
    assert not isinstance(raised.value, TargetRefused)
    assert raised.value.settings == (target_variable(P2),)
    assert "tidb:reader" in str(raised.value)
    assert server.connected == []


def test_a_reader_user_that_is_the_writer_s_is_refused(server: FakeMySQL) -> None:
    environ = reader_settings(TIDB_READER_USER=WRITER, TIDB_READER_PASSWORD=PASSWORDS[WRITER])
    with pytest.raises(TargetRefused, match="is the writer identity") as raised:
        tidb_reader(_setting(), environ, False)
    assert raised.value.settings == ("TIDB_READER_USER", "TIDB_WRITER_USER")
    _never_shown(raised.value)
    # Connectors refuse a reader user that is the administrator's.
    environ = reader_settings(TIDB_USER=READER)
    with pytest.raises(TargetError, match="TIDB_READER_USER") as invalid:
        tidb_reader(_setting(), environ, False)
    _never_shown(invalid.value)
    assert server.connected == []


def test_missing_pymysql_is_an_error_naming_the_extra(
    tmp_path: Path, placed: Placed, server: FakeMySQL, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "pymysql", None)
    assert not relational.driver_installed()
    with pytest.raises(TargetError, match=r"needs PyMySQL.*its mysql extra") as raised:
        tidb_reader(_setting(), reader_settings(), False)
    assert "data-platform-access[mysql]" in str(raised.value)
    client = _client(tmp_path, placed)
    with pytest.raises(ResolutionError, match=r"no usable target.*mysql extra") as through:
        _remote(client, placed)
    _never_shown(through.value)
    assert server.connected == []


@pytest.mark.parametrize(
    ("changes", "names"),
    [
        ({"TIDB_HOST": None}, ("TIDB_HOST",)),
        ({"TIDB_DATABASE": None}, ("TIDB_DATABASE",)),
        ({"TIDB_READER_PASSWORD": None}, ("TIDB_READER_PASSWORD",)),
        ({"TIDB_READER_USER": None, "TIDB_READER_PASSWORD": None}, ("TIDB_READER_USER",)),
        ({"TIDB_PORT": "not-a-port"}, ("TIDB_PORT",)),
        ({"TIDB_DATABASE": "mysql"}, ("TIDB_DATABASE",)),
        ({"TIDB_HOST": "db_example.invalid/x?password=example"}, ("TIDB_HOST",)),
    ],
)
def test_missing_or_invalid_settings_name_the_variables_never_their_values(
    server: FakeMySQL, changes: dict[str, str | None], names: tuple[str, ...]
) -> None:
    with pytest.raises(TargetError, match="reader role of provider example-b") as raised:
        tidb_reader(_setting(), reader_settings(**changes), False)
    error = raised.value
    for name in names:
        assert name in str(error) and name in error.settings
    _never_shown(error)
    assert "password=example" not in str(error)
    assert server.connected == []


def test_settings_files_are_never_read(
    server: FakeMySQL, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A settings file connectors would read with a root: the reader passes none.
    (tmp_path / ".env.tidb").write_text(
        "".join(f"{name}={value}\n" for name, value in reader_settings().items()),
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    with pytest.raises(TargetError, match="TIDB_HOST") as raised:
        tidb_reader(_setting(), {}, False)
    assert "TIDB_READER_USER" in raised.value.settings
    _never_shown(raised.value)


def test_tls_is_verified_for_every_host_but_this_machine(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    for flag in ("TIDB_SSL_VERIFY_CERT", "TIDB_SSL_VERIFY_IDENTITY"):
        with pytest.raises(TargetError, match=flag):
            tidb_reader(_setting(), reader_settings(**{flag: "false"}), False)
    # A remote host is read over verified TLS.
    _remote(_client(tmp_path / "remote", placed), placed)
    context = server.connected[-1]["ssl"]
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode is ssl.CERT_REQUIRED and context.check_hostname
    # TLS is off only for this machine, through connectors' documented flags.
    loopback = _client(
        tmp_path / "loopback",
        placed,
        TIDB_HOST="127.0.0.1",
        TIDB_SSL_VERIFY_CERT="false",
        TIDB_SSL_VERIFY_IDENTITY="false",
    )
    _remote(loopback, placed)
    assert server.connected[-1]["ssl"] is None and server.connected[-1]["host"] == "127.0.0.1"


# The read: the ledger, the types, then the whole table, read-only ------------------------------


@pytest.mark.parametrize("dataset", DATASETS)
def test_remote_select_reads_the_ledger_then_the_types_then_the_whole_table(
    tmp_path: Path, placed: Placed, server: FakeMySQL, opened: Opened, dataset: str
) -> None:
    result = _remote(_client(tmp_path, placed), placed, dataset)
    (record,) = result.records
    assert record.role == "serving" and record.provider_id == P2 and record.verified
    assert record.content_sha256 is not None and record.least_privilege is True
    _same(result.value, ordered(_canonical(placed, dataset)))
    assert opened.targets == [P2] and opened.artifacts == []
    physical = server.named(dataset.split(".")[1] + "__")
    names = ", ".join(f"`{name}`" for name in _canonical(placed, dataset).schema.names)
    statements = [(item.sql, item.params) for item in server.of(READER)]
    assert statements == [
        (COUNT_TABLES, (LEDGER,)),
        (statements[1][0], (dataset, placed.base.parquet(dataset))),
        (COLUMNS, (physical,)),
        (f"SELECT {names} FROM `{physical}`", None),
    ]
    assert statements[1][0].startswith(_LEDGER_SELECT_START)
    # Only reads reached the server, each in its own transaction, committed; nothing else.
    assert server.of(WRITER) == [] and len(server.statements) == 4
    assert all(is_read_only_statement(sql) for sql, _ in statements)
    assert [event for _, event in server.events] == [
        "connect",
        *(["begin", "commit"] * 4),
        "close",
    ]
    (connected,) = server.connected
    assert connected["user"] == READER and connected["autocommit"] is False
    assert connected["init_command"] == Timeouts().init_command()


def test_each_read_opens_a_read_only_client_whose_guard_refuses_a_write(
    tmp_path: Path, placed: Placed, server: FakeMySQL, monkeypatch: pytest.MonkeyPatch
) -> None:
    built: list[MySQLClient] = []
    original = MySQLClient

    def recording(*args: Any, **kwargs: Any) -> MySQLClient:
        built.append(original(*args, **kwargs))
        return built[-1]

    monkeypatch.setattr(relational, "MySQLClient", recording)
    _remote(_client(tmp_path, placed), placed)
    (client,) = built
    assert client.read_only is True
    # Its guard refuses a write before the statement reaches the server, even the reader's.
    sent = list(server.statements)
    with pytest.raises(ReadOnlyViolation):
        client.execute(f"DELETE FROM `{LEDGER}`")
    assert server.statements == sent


def test_limit_columns_and_filters_never_reach_sql(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    client = _client(tmp_path, placed)
    asked: list[dict[str, Any]] = [
        {},
        {"limit": 1},
        {"columns": ["count"]},
        {"filters": [("region", "==", "north")]},
        {"columns": ["year"], "filters": [("count", ">", 3)], "limit": 2},
    ]
    sent = []
    for kwargs in asked:
        server.statements.clear()
        _remote(client, placed, **kwargs)
        sent.append([(item.sql, item.params) for item in server.statements])
    assert all(statements == sent[0] for statements in sent)
    data, params = sent[0][-1]
    assert params is None and not any(word in data for word in ("WHERE", "LIMIT", "ORDER"))
    assert not any("north" in f"{sql} {params}" for sql, params in sent[0])


def test_select_orders_the_verified_rows_then_projects_filters_and_limits(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    # A server returns rows in no promised order: here, the reverse of the Parquet's.
    for name in (server.named("counts__"), server.named("observations__")):
        server.tables[name].rows.reverse()
    client = _client(tmp_path, placed)
    whole = _remote(client, placed).value
    assert whole.to_pydict() == {
        "region": ["north", "north", "south"],
        "year": [2020, 2021, 2020],
        "count": [3, 5, 4],
    }
    assert _remote(client, placed, limit=2).value.to_pydict() == whole.slice(0, 2).to_pydict()
    assert _remote(client, placed, limit=99).value.to_pydict() == whole.to_pydict()
    shaped = _remote(client, placed, columns=["count"], filters=[("year", "==", 2020)], limit=1)
    assert shaped.value.to_pydict() == {"count": [3]}
    # The same rows in the same order from the canonical Parquet, whatever order it holds.
    canonical = client.relational.select(COUNTS, version=placed.version, policy="canonical")
    assert canonical.records[0].role == "canonical" and canonical.records[0].provider_id == P1
    _same(canonical.value, whole)
    observations = _remote(client, placed, OBSERVATIONS).value
    assert observations.to_pydict() == {"year": [2020, 2021], "value": [1.5, None]}


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "2"])
def test_a_bad_limit_is_refused_before_anything_is_read(
    tmp_path: Path, placed: Placed, server: FakeMySQL, opened: Opened, limit: object
) -> None:
    with pytest.raises(TypeError, match="limit is a positive integer"):
        _remote(_client(tmp_path, placed), placed, limit=limit)
    assert opened.targets == [] and server.connected == []


def test_a_ledger_entry_for_another_parquet_pin_is_never_used(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    index = [row[0] for row in server.ledger_rows()].index(COUNTS)
    server.set_ledger(index, "parquet_sha256", "f" * 64)
    with pytest.raises(ResolutionError, match="records no accepted copy") as raised:
        _remote(_client(tmp_path / "remote", placed), placed)
    _never_shown(raised.value)
    assert _reads(server) == [COUNT_TABLES, _reads(server)[1]]
    assert server.of(READER)[1].params == (COUNTS, placed.base.parquet(COUNTS))
    # Preferred moves on to the canonical Parquet, never to the other entry or another version.
    server.statements.clear()
    client = _client(tmp_path / "preferred", placed, health={P2: Health.HEALTHY})
    result = client.relational.select(COUNTS, version=placed.version, policy="preferred")
    assert result.records[0].provider_id == P1 and result.records[0].role == "canonical"
    assert len(_reads(server)) == 2


def test_a_ledger_that_returns_another_entry_is_refused(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    # A server that ignores the ledger query's conditions returns the other table's entry first.
    server.ledger_ignores_conditions = True
    rows = server.ledger_rows()
    rows.insert(0, rows.pop([row[0] for row in rows].index(OBSERVATIONS)))
    with pytest.raises(VerificationFailed, match="entry of another table or pin") as raised:
        _remote(_client(tmp_path, placed), placed)
    _never_shown(raised.value)
    assert len(_reads(server)) == 2


def test_a_ledger_content_mismatch_is_refused_before_any_row_is_read(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    index = [row[0] for row in server.ledger_rows()].index(COUNTS)
    server.set_ledger(index, "content_sha256", "e" * 64)
    with pytest.raises(VerificationFailed, match=f"records the content {'e' * 64}") as raised:
        _remote(_client(tmp_path, placed), placed)
    assert "No row of it was read" in str(raised.value)
    assert _reads(server)[2:] == []
    _never_shown(raised.value)


def test_a_ledger_entry_of_another_catalogue_is_refused_before_any_row_is_read(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    index = [row[0] for row in server.ledger_rows()].index(COUNTS)
    other = "f" * 64
    server.set_ledger(index, "catalog_sha256", other)
    client = _client(tmp_path, placed, health={P2: Health.HEALTHY})
    with pytest.raises(VerificationFailed, match=f"records the catalogue {other}") as raised:
        _remote(client, placed)
    assert f"base catalogue {placed.base.catalog_sha256}" in str(raised.value)
    assert "No row of it was read" in str(raised.value)
    assert _reads(server)[2:] == []
    _never_shown(raised.value)
    # Preferred moves on to the canonical Parquet, never to another entry.
    result = client.relational.select(COUNTS, version=placed.version, policy="preferred")
    assert result.records[0].provider_id == P1 and result.records[0].role == "canonical"
    # A table that names no base catalogue (ServingTable.catalog_sha256 None) is refused before
    # anything is read, as every serving reader refuses it: no connection, no statement, not
    # even the ledger lookup. Through the client, ServingTable.of always sets it.
    source = _mixed()
    assert publish_source(server, source).status == "published"
    mixed = [row[0] for row in server.ledger_rows()].index(source.dataset_id)
    server.set_ledger(mixed, "catalog_sha256", other)
    server.statements.clear()
    server.events.clear()
    connected = len(server.connected)
    with pytest.raises(VerificationFailed, match="names no base catalogue") as unknown:
        _mixed_read(server, source, catalogue=False)
    assert "the ledger's catalogue cannot be checked. Nothing was read." in str(unknown.value)
    assert unknown.value.locations == (f"location {P2} (serving, mysql/table)",)
    assert server.statements == [] and server.events == []
    assert len(server.connected) == connected
    _never_shown(unknown.value)
    with pytest.raises(VerificationFailed, match=f"records the catalogue {other}"):
        _mixed_read(server, source)


def test_the_ledger_row_count_is_checked_before_any_row_is_read(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    index = [row[0] for row in server.ledger_rows()].index(COUNTS)
    server.set_ledger(index, "row_count", 4)
    with pytest.raises(VerificationFailed, match="records 4 row\\(s\\) where the table declares 3"):
        _remote(_client(tmp_path / "count", placed), placed)
    assert _reads(server)[2:] == []
    # Over the serving limit: a limit refused, which stops preferred as well.
    server.statements.clear()
    server.set_ledger(index, "row_count", MAX_SERVING_ROWS + 1)
    client = _client(tmp_path / "limit", placed, health={P2: Health.HEALTHY})
    with pytest.raises(PolicyRefused, match="over the 2000000-row limit"):
        client.relational.select(COUNTS, version=placed.version, policy="preferred")
    assert _reads(server)[2:] == []


def test_a_type_family_mismatch_is_refused_before_any_row_is_read(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    table = server.tables[server.named("counts__")]
    table.columns[2] = ("count", "text")
    with pytest.raises(VerificationFailed, match="column 3 \\(count\\) is of the text family"):
        _remote(_client(tmp_path / "family", placed), placed)
    assert _reads(server) == [COUNT_TABLES, _reads(server)[1], COLUMNS]
    # A renamed column, and a table that is not there, are refused the same way.
    for columns, reason in (
        ([("region", "varchar(255)"), ("years", "int"), ("count", "bigint")], "column 2 is not"),
        ([], "0 column\\(s\\) where the table declares 3"),
    ):
        server.statements.clear()
        table.columns[:] = columns
        with pytest.raises(VerificationFailed, match=reason) as raised:
            _remote(_client(tmp_path / reason[:8], placed), placed)
        assert "years" not in str(raised.value)
        assert len(_reads(server)) == 3


def test_the_physical_table_comes_from_the_ledger_and_is_quoted(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    index = [row[0] for row in server.ledger_rows()].index(COUNTS)
    server.tables["moved_copy"] = server.tables.pop(server.named("counts__"))
    server.set_ledger(index, "table_name", "moved_copy")
    _remote(_client(tmp_path / "moved", placed), placed)
    assert _reads(server)[-1] == "SELECT `region`, `year`, `count` FROM `moved_copy`"
    # A name that is not a plain identifier is refused, never sent.
    server.statements.clear()
    server.set_ledger(index, "table_name", "moved_copy`; DROP TABLE `x")
    with pytest.raises(ResolutionError, match="could not be read \\(ValueError\\)"):
        _remote(_client(tmp_path / "unsafe", placed), placed)
    assert len(_reads(server)) == 2 and not any("DROP" in sql for sql in _reads(server))


def test_one_changed_cell_is_verification_failed(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    rows = server.tables[server.named("counts__")].rows
    rows[1] = (*rows[1][:2], 98765)
    with pytest.raises(
        VerificationFailed, match="do not verify: its canonical content hash"
    ) as raised:
        _remote(_client(tmp_path, placed), placed)
    assert "98765" not in str(raised.value)
    _never_shown(raised.value)


def test_server_errors_carry_no_host_user_or_statement(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    client = _client(tmp_path / "password", placed, TIDB_READER_PASSWORD="example-wrong-password")
    with pytest.raises(ResolutionError, match="could not be read \\(MySQLError\\)") as raised:
        _remote(client, placed)
    cause = raised.value.__cause__
    assert isinstance(cause, MySQLError) and cause.code == 1045
    _never_shown(raised.value)
    assert "example-wrong-password" not in f"{raised.value} {cause}"
    # A copy that is gone has no columns: refused before any row is read.
    del server.tables[server.named("counts__")]
    with pytest.raises(VerificationFailed, match="0 column"):
        _remote(_client(tmp_path / "gone", placed), placed)


# Values: the publisher's read-back, hashed as published -----------------------------------------


MIXED_COLUMNS = (
    ("key", "VARCHAR"),
    ("flag", "BOOLEAN"),
    ("day", "DATE"),
    ("at", "TIMESTAMP"),
    ("amount", "DOUBLE"),
    ("total", "BIGINT"),
    ("small", "INTEGER"),
    ("note", "VARCHAR"),
    ("price", "DECIMAL(10,2)"),
)
_DAY = datetime.date(2024, 1, 2)
_AT = datetime.datetime(2024, 1, 2, 3, 4, 5, 6)
MIXED_ROWS: tuple[tuple[object, ...], ...] = (
    ("a", True, _DAY, _AT, 1.5, 2**40, 7, "x", Decimal("1.25")),
    ("b", False, None, None, None, None, None, None, None),
    ("c", None, _DAY, datetime.datetime(2000, 1, 1), -0.25, -1, 0, "", Decimal("0.10")),
)


def _mixed(rows: tuple[tuple[object, ...], ...] = MIXED_ROWS) -> SourceTable:
    return SourceTable(
        dataset_id="example.mixed",
        name="mixed",
        columns=MIXED_COLUMNS,
        keys=("key",),
        catalog_sha256="a" * 64,
        parquet_sha256="b" * 64,
        rows=rows,
    )


def _mixed_read(
    server: FakeMySQL, source: SourceTable, *, catalogue: bool = True
) -> tuple[ExpectedContent, tuple[Sequence[str], Sequence[Sequence[object]]]]:
    """Read the published ``source`` back with the reader, and what its rows must verify as;
    without ``catalogue``, the table carries no base catalogue identity."""
    plan = PublicationPlan.build(source)
    table = ServingTable(
        dataset_id=source.dataset_id,
        parquet_sha256=source.parquet_sha256,
        content_sha256=plan.content_sha256,
        columns=MIXED_COLUMNS,
        rows=len(source.rows),
        size_bytes=1,
        catalog_sha256=source.catalog_sha256 if catalogue else None,
    )
    location = rows_location(P2, plan.content_sha256, engine=ENGINE, format=FORMAT)
    reader = tidb_reader(_setting(), reader_settings(), True)
    assert isinstance(reader, MySQLTableReader) and "connector" not in repr(reader)
    expected = ExpectedContent(
        label=location.label,
        columns=source.column_names,
        content_sha256=plan.content_sha256,
        rows=len(source.rows),
    )
    return expected, reader.read_rows(_setting(), location, table)


def test_booleans_dates_timestamps_and_decimals_hash_as_they_were_published(
    server: FakeMySQL,
) -> None:
    source = _mixed()
    assert publish_source(server, source).status == "published"
    stored = server.tables[server.named("mixed__")]
    assert dict(stored.columns)["flag"] == "tinyint(1)" and stored.rows[0][1] == 1
    expected, (names, rows) = _mixed_read(server, source)
    verify_rows(names, rows, expected)
    assert sorted(rows, key=lambda row: str(row[0])) == list(MIXED_ROWS)
    flags = [row[1] for row in rows]
    assert all(value is None or type(value) is bool for value in flags)
    for index, (_, kind) in enumerate(MIXED_COLUMNS):
        pa.array([row[index] for row in rows], type=ARROW_TYPES.get(kind))


def test_a_boolean_column_holding_another_integer_is_not_converted(server: FakeMySQL) -> None:
    source = _mixed()
    publish_source(server, source)
    stored = server.tables[server.named("mixed__")]
    stored.rows[0] = (stored.rows[0][0], 2, *stored.rows[0][2:])
    expected, (names, rows) = _mixed_read(server, source)
    assert [row[1] for row in rows if row[0] == "a"] == [2]
    with pytest.raises(VerificationFailed, match="canonical content hash"):
        verify_rows(names, rows, expected)


def test_the_expected_families_are_connectors_publication_plan_s(placed: Placed) -> None:
    for source in (_mixed(), *(source_of(placed.base, dataset) for dataset in DATASETS)):
        plan = PublicationPlan.build(source)
        assert expected_families(source.columns) == plan.expected_families()
    with pytest.raises(ValueError, match="No MySQL mapping"):
        expected_families([("value", "INTERVAL")])


# The router decides -----------------------------------------------------------------------------


def test_offline_never_builds_a_target_or_a_driver(
    tmp_path: Path, placed: Placed, server: FakeMySQL, opened: Opened
) -> None:
    client = _client(tmp_path, placed)
    with pytest.raises(NotInCache):
        client.relational.select(COUNTS, version=placed.version, policy="offline")
    # Cached under canonical, then served offline from the cache.
    client.relational.select(COUNTS, version=placed.version, policy="canonical")
    result = client.relational.select(COUNTS, version=placed.version, policy="offline", limit=1)
    assert result.records[0].from_cache and result.records[0].role == "canonical"
    assert opened.targets == [P1] and server.connected == [] and server.statements == []


def test_canonical_reads_the_canonical_parquet_never_the_serving_copy(
    tmp_path: Path, placed: Placed, server: FakeMySQL, opened: Opened
) -> None:
    client = _client(tmp_path, placed, health={P2: Health.HEALTHY, P1: Health.DEGRADED})
    result = client.relational.select(COUNTS, version=placed.version, policy="canonical")
    assert result.records[0].provider_id == P1 and result.records[0].role == "canonical"
    assert result.records[0].content_sha256 is None
    assert opened.targets == [P1] and server.connected == []
    assert client.cache.path(EntryKind.PARQUET, placed.base.parquet(COUNTS)).exists()


def test_preferred_moves_on_after_a_changed_cell_and_remote_does_not(
    tmp_path: Path, placed: Placed, server: FakeMySQL, opened: Opened
) -> None:
    client = _client(tmp_path / "healthy", placed, health={P2: Health.HEALTHY})
    result = client.relational.select(COUNTS, version=placed.version, policy="preferred")
    assert result.records[0].provider_id == P2 and result.records[0].role == "serving"
    rows = server.tables[server.named("counts__")].rows
    rows[0] = (rows[0][0], rows[0][1], 1000)
    client = _client(tmp_path / "moved-on", placed, health={P2: Health.HEALTHY})
    result = client.relational.select(COUNTS, version=placed.version, policy="preferred")
    assert result.records[0].provider_id == P1 and result.records[0].role == "canonical"
    assert opened.targets == [P2, P2, P1]
    _same(result.value, ordered(_canonical(placed, COUNTS)))
    with pytest.raises(VerificationFailed) as raised:
        _remote(_client(tmp_path / "remote", placed), placed)
    assert raised.value.locations[-1] == f"location {P2} (serving, mysql/table)"
    assert opened.targets == [P2, P2, P1, P2]


def test_a_v2_version_reads_the_canonical_parquet_exactly_like_load(
    tmp_path: Path, placed: Placed, server: FakeMySQL
) -> None:
    client = _client(tmp_path, placed)
    version = placed.base.catalog_sha256
    fetched = client.relational.select(COUNTS, version=version, columns=["count", "region"])
    assert fetched.records[0].provider_id == "local" and fetched.records[0].transport == "archive"
    selected = client.relational.select(COUNTS, version=version, columns=["count", "region"])
    loaded = client.load(COUNTS, version=version, columns=["count", "region"])
    assert selected.metadata == loaded.metadata and loaded.records[0].from_cache
    _same(selected.value, ordered(loaded.value))
    _same(fetched.value, selected.value)
    for policy in ("preferred", "remote"):
        with pytest.raises(PolicyNotSupported):
            client.relational.select(COUNTS, version=version, policy=policy)
    assert server.connected == []
