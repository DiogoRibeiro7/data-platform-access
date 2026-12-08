"""Scenario D: a pinned table read from its analytical serving copy, verified, in local DuckDB.

A publisher archives a generic Silver base, then publishes each of its tables with
data-platform-connectors' own MotherDuck publication (``TablePlan.build`` and ``publish``: the
content-addressed table, the reconciliation gates, the ledger entry) into a local DuckDB
database file, as it would into MotherDuck. A placement catalogue lists every table at P1
(canonical, the Parquet artifact in a local directory) and at P2 (the DuckDB copy, engine
``duckdb``, format ``table``), whose receipt is the table's canonical content hash. The research
machine's target for P2 is ``duckdb:<path>``, and the reader of ``data_platform_access.
analytical`` is installed.

Under ``remote`` (``provider=P2``) and ``preferred`` (P2 reported healthy) the client reads the
copy, read-only, through the provider's ledger entry for exactly the pinned table, verifies it
by its content hash, and returns exactly the canonical read, with metadata naming P2 as a
serving copy. One changed cell, a dropped column and a ledger whose content hash differs are
each ``VerificationFailed`` under ``remote`` (the last two before any row is read), and
``preferred`` moves on to the canonical location. The reader opens the file read-only: a write
through its connection fails, it runs only single ``SELECT`` statements, the file's bytes do not
change, and its connection cannot load or install a DuckDB extension. Every test runs inside the
network guard with nothing allowed.
"""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from data_platform_connectors.analytical.engine import AnalyticalError
from data_platform_connectors.analytical.motherduck.publication import LEDGER, Receipt
from support.analytical_copy import (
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
    P1,
    P2,
    isolated_providers,
    location,
    provider_copy,
    publish_placements,
    table_content,
)

from data_platform_access import analytical
from data_platform_access import targets as targets_module
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import VerificationFailed
from data_platform_access.placements import TablePlacement
from data_platform_access.result import RetrievalMetadata
from data_platform_access.router import Health, Router
from data_platform_access.targets import (
    TARGETS_VARIABLE,
    Targets,
    register_reader,
    target_variable,
)

SERVING = f"location {P2} (serving, duckdb/table)"


@dataclass(frozen=True)
class Scenario:
    base: Published
    version: str
    """The placement catalogue: P1 canonical, P2 the DuckDB copy with a content receipt."""
    p1: Path
    published: Path
    """The database file connectors' publication wrote."""
    receipts: dict[str, Receipt]


@pytest.fixture(scope="module")
def scenario(tmp_path_factory: pytest.TempPathFactory) -> Scenario:
    root = tmp_path_factory.mktemp("scenario-d")
    base = build_archive(root / "work", root / "archive")
    p1 = provider_copy(base, root / "providers" / P1)
    published = database_file(root / "publisher")
    receipts = publish_copy(base, published)
    tables = [
        TablePlacement(
            dataset,
            base.parquet(dataset),
            (location(P1, base.parquet(dataset)), copy_location(P2, base, dataset)),
            table_content(base, dataset),
        )
        for dataset in DATASETS
    ]
    return Scenario(base, publish_placements(base, tables), p1, published, receipts)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture(autouse=True)
def _installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The analytical reader installed, as a composition root installs it, in a reader registry
    of the test's own (which keeps the object-storage reader of P1's Parquet)."""
    isolated_providers(monkeypatch)
    monkeypatch.setattr(targets_module, "_readers", dict(targets_module._readers))
    register_reader(analytical.READER)


@pytest.fixture
def copy(tmp_path: Path, scenario: Scenario) -> Path:
    """P2's database file on this machine: a copy of what the publisher wrote."""
    target = database_file(tmp_path / "p2")
    target.parent.mkdir()
    shutil.copyfile(scenario.published, target)
    return target


@pytest.fixture
def statements(monkeypatch: pytest.MonkeyPatch) -> Statements:
    return record_statements(monkeypatch)


def _settings(scenario: Scenario, copy: Path) -> dict[str, str]:
    return {
        TARGETS_VARIABLE: f"{P1},{P2}",
        target_variable(P1): f"local:{scenario.p1}",
        target_variable(P2): f"duckdb:{copy}",
    }


def _client(root: Path, scenario: Scenario, copy: Path, *, healthy: bool = False) -> DataClient:
    health = {P2: Health.HEALTHY} if healthy else {}
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(scenario.base.archive),
        router=Router(Targets(_settings(scenario, copy)), health=health),
    )


def _sorted(table: pa.Table) -> pa.Table:
    return table.sort_by([(name, "ascending") for name in table.column_names])


def _same(found: pa.Table, expected: pa.Table) -> None:
    """The same names, types and rows; the copy's row order is not the Parquet file's."""
    assert found.schema.names == expected.schema.names
    assert found.schema.types == expected.schema.types
    assert _sorted(found).to_pydict() == _sorted(expected).to_pydict()


def _canonical(root: Path, scenario: Scenario, copy: Path, dataset: str) -> pa.Table:
    """The table read from its canonical Parquet at P1, by a client of its own."""
    client = _client(root / "canonical", scenario, copy)
    result = client.load(dataset, version=scenario.version, policy="canonical")
    assert result.records[0].provider_id == P1
    return result.value


def _read(
    client: DataClient, scenario: Scenario, dataset: str, policy: str
) -> tuple[pa.Table, RetrievalMetadata]:
    provider = P2 if policy == "remote" else None
    result = client.load(dataset, version=scenario.version, policy=policy, provider=provider)
    (record,) = result.records
    return result.value, record


def test_the_copy_is_connectors_own_accepted_publication(scenario: Scenario) -> None:
    for dataset in DATASETS:
        receipt = scenario.receipts[dataset]
        assert receipt.status == "published"
        assert set(receipt.gates.values()) == {"passed"} and "content-sha256" in receipt.gates
        # The hash the publication recorded is the one the placement catalogue records.
        assert receipt.plan.content_sha256 == table_content(scenario.base, dataset)
        assert receipt.plan.source.catalog_sha256 == scenario.base.catalog_sha256


@pytest.mark.parametrize("policy", ["remote", "preferred"])
@pytest.mark.parametrize("dataset", DATASETS)
def test_the_copy_reads_verified_and_equal_to_the_canonical_read(
    tmp_path: Path,
    scenario: Scenario,
    copy: Path,
    statements: Statements,
    dataset: str,
    policy: str,
) -> None:
    before = file_sha256(copy)
    client = _client(tmp_path, scenario, copy, healthy=True)
    found, record = _read(client, scenario, dataset, policy)
    assert record.describe() == {
        "schema_version": 2,
        "dataset_id": dataset,
        "catalog_sha256": scenario.version,
        "artifact_sha256": scenario.base.parquet(dataset),
        "content_sha256": table_content(scenario.base, dataset),
        "size_bytes": scenario.base.size(dataset),
        "policy": policy,
        "provider_id": P2,
        "role": "serving",
        "transport": "archive",
        "from_cache": False,
        "verified": True,
        "least_privilege": None,
    }
    # Nothing was cached or written, and only single SELECT statements ran.
    assert not client.cache.path(EntryKind.PARQUET, scenario.base.parquet(dataset)).exists()
    assert file_sha256(copy) == before
    assert statements.writes == [] and set(statements.types()) == {("SELECT",)}
    _same(found, _canonical(tmp_path, scenario, copy, dataset))


def test_columns_and_filters_apply_after_the_whole_copy_is_verified(
    tmp_path: Path, scenario: Scenario, copy: Path, statements: Statements
) -> None:
    client = _client(tmp_path, scenario, copy)
    result = client.load(
        COUNTS,
        version=scenario.version,
        policy="remote",
        provider=P2,
        columns=["count"],
        filters=[("region", "==", "north")],
    )
    assert sorted(result.value.column("count").to_pylist()) == [3, 5]
    # The copy was read whole: every declared column, and no condition reached SQL.
    table = plan(scenario.base, COUNTS).table
    assert statements.reading(table)[-1] == (
        f'SELECT "region", "year", "count" FROM {qualified(table)}'
    )
    assert not any("north" in sql for sql in statements.queries)


def _change(copy: Path, sql: str, *parameters: object) -> None:
    with writable(copy) as connection:
        connection.execute(sql, list(parameters))


def _failures(
    tmp_path: Path, scenario: Scenario, copy: Path, statements: Statements, *, rows_read: bool
) -> VerificationFailed:
    """``remote`` raises VerificationFailed; ``preferred`` moves on to the canonical location."""
    client = _client(tmp_path, scenario, copy, healthy=True)
    with pytest.raises(VerificationFailed) as raised:
        client.load(COUNTS, version=scenario.version, policy="remote", provider=P2)
    error = raised.value
    assert error.locations[-1] == SERVING
    table = plan(scenario.base, COUNTS).table
    read = [sql for sql in statements.reading(table) if not sql.startswith("SELECT count(*)")]
    assert bool(read) is rows_read
    assert statements.writes == []
    found, record = _read(client, scenario, COUNTS, "preferred")
    assert (record.provider_id, record.role, record.schema_version) == (P1, "canonical", 1)
    _same(found, _canonical(tmp_path, scenario, copy, COUNTS))
    return error


def test_one_changed_cell_is_verification_failed(
    tmp_path: Path, scenario: Scenario, copy: Path, statements: Statements
) -> None:
    table = qualified(plan(scenario.base, COUNTS).table)
    _change(copy, f'UPDATE {table} SET "count" = 987654321 WHERE year = 2021')
    error = _failures(tmp_path, scenario, copy, statements, rows_read=True)
    assert error.policy == "remote" and "do not verify" in str(error)
    assert "987654321" not in str(error)


def test_a_dropped_column_is_verification_failed_before_any_row_is_read(
    tmp_path: Path, scenario: Scenario, copy: Path, statements: Statements
) -> None:
    table = qualified(plan(scenario.base, COUNTS).table)
    _change(copy, f'ALTER TABLE {table} DROP COLUMN "count"')
    error = _failures(tmp_path, scenario, copy, statements, rows_read=False)
    assert "the declared column 3 (count BIGINT) is missing" in str(error)


def test_a_ledger_content_mismatch_is_refused_before_reading(
    tmp_path: Path, scenario: Scenario, copy: Path, statements: Statements
) -> None:
    _change(
        copy,
        f"UPDATE {qualified(LEDGER)} SET content_sha256 = ? WHERE dataset_id = ?",
        "f" * 64,
        COUNTS,
    )
    error = _failures(tmp_path, scenario, copy, statements, rows_read=False)
    assert "records another content hash" in str(error) and "f" * 64 not in str(error)
    table = plan(scenario.base, COUNTS).table
    assert statements.reading(table) == []


def test_the_reader_opens_the_file_read_only_and_loads_no_extension(
    scenario: Scenario, copy: Path
) -> None:
    reader = Targets(_settings(scenario, copy)).open(copy_location(P2, scenario.base, COUNTS))
    assert isinstance(reader, analytical.AnalyticalReader) and reader.kind == "duckdb"
    table = qualified(plan(scenario.base, COUNTS).table)
    with duckdb.connect(":memory:") as fresh:
        built_in = fresh.execute("SELECT extension_name FROM duckdb_extensions() WHERE loaded")
        expected = set(built_in.fetchall())
    with reader.engine() as engine:
        with pytest.raises(duckdb.Error, match="read-only"):
            engine.connection.execute(f'UPDATE {table} SET "count" = 0')
        with pytest.raises(AnalyticalError, match="read-only"):
            engine.execute(f'UPDATE {table} SET "count" = 0')
        with pytest.raises(AnalyticalError, match="only one SELECT"):
            engine.query("INSTALL httpfs")
        settings = engine.query(
            "SELECT current_setting('autoload_known_extensions'), "
            "current_setting('autoinstall_known_extensions'), "
            "current_setting('lock_configuration')"
        ).rows
        assert settings == ((False, False, True),)
        assert engine.scalar(f"SELECT count(*) FROM {table}") == 3
        loaded = engine.query("SELECT extension_name FROM duckdb_extensions() WHERE loaded")
        assert set(loaded.rows) == expected
        assert not {("httpfs",), ("motherduck",)} & set(loaded.rows)
