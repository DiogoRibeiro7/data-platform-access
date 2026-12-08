"""Scenario B: a table served from TiDB (or MySQL) is read as rows, verified, as Arrow.

A synthetic generic Silver table is curated and archived by the lakehouse's own code, then
published with data-platform-connectors' own ``publish`` (its ``MySQLSink`` as the writer, its
``MySQLVerifier`` as the separate read-only identity) into an in-memory MySQL-protocol server,
which records its acceptance in the provider's ledger. A placement catalogue lists the table's
canonical Parquet at P1 and the copy at P2 (engine ``mysql``, format ``table``) with a receipt
for the table's canonical content hash. The research machine has P2's target ``tidb:reader``
and connectors' reader-role settings; PyMySQL is a stand-in that connects to the server.

Access reads the table under ``remote`` (naming P2) and under ``preferred`` (P2 healthy): the
Arrow table equals the canonical Parquet read, and the metadata names the serving role, P2 and a
verified read. One changed cell is ``VerificationFailed``; a ledger that records another content
hash is refused before any row is read. Only read statements reach the server from the reader:
the ledger lookup, the column types and one ``SELECT`` of the whole table. Every test runs
inside the network guard with nothing allowed: no socket is opened.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from data_platform_connectors.relational.mysql.client import is_read_only_statement
from data_platform_connectors.relational.mysql.publication import LEDGER
from support.curated_archive import COUNTS, Published, build_archive
from support.fake_mysql import (
    COLUMNS,
    COUNT_TABLES,
    READER,
    SECRETS,
    WRITER,
    FakeMySQL,
    install_pymysql,
    place_copies,
    publish_copy,
    target_settings,
)
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import P1, P2, artifact_key, isolated_providers, table_content

from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import VerificationFailed
from data_platform_access.relational import ordered
from data_platform_access.router import Health, Router
from data_platform_access.targets import Targets


@dataclass(frozen=True)
class Served:
    base: Published
    version: str
    p1: Path
    server: FakeMySQL
    table: str
    """The copy's physical table, as the ledger records it."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def served(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Served:
    isolated_providers(monkeypatch)
    base = build_archive(tmp_path / "work", tmp_path / "archive")
    p1 = tmp_path / "providers" / P1
    parquet = artifact_key(base.parquet(COUNTS))
    (p1 / parquet).parent.mkdir(parents=True)
    (p1 / parquet).write_bytes((base.archive / parquet).read_bytes())
    server = FakeMySQL()
    receipt = publish_copy(server, base, COUNTS)
    # Connectors' publication verified the copy as the reader identity and recorded it.
    assert receipt.status == "published"
    assert receipt.gates == {
        "schema": "passed",
        "row-count": "passed",
        "content-sha256": "passed",
        "ledger": "passed",
    }
    assert receipt.plan.content_sha256 == table_content(base, COUNTS)
    assert [row[0] for row in server.ledger_rows()] == [COUNTS]
    server.statements.clear()
    server.events.clear()
    install_pymysql(monkeypatch, server)
    return Served(base, place_copies(base, P1, P2), p1, server, receipt.table)


def _client(root: Path, served: Served) -> DataClient:
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(served.base.archive),
        router=Router(Targets(target_settings(P1, served.p1, P2)), health={P2: Health.HEALTHY}),
    )


def _canonical(served: Served) -> pa.Table:
    """The table read straight from its canonical Parquet file."""
    return pq.read_table(served.base.archive / artifact_key(served.base.parquet(COUNTS)))


def _same(found: pa.Table, expected: pa.Table) -> None:
    """The same names, types and values; rows read from a copy are nullable, as the catalogue
    declares no nullability."""
    assert found.schema.names == expected.schema.names
    assert found.schema.types == expected.schema.types
    assert found.to_pydict() == expected.to_pydict()


def _reads(served: Served) -> list[str]:
    return [item.sql for item in served.server.of(READER)]


def _ledger_lookup(sql: str) -> str:
    """The one SELECT of the ledger: one entry, by dataset and Parquet pin, nothing else."""
    assert sql.startswith("SELECT ")
    assert sql.endswith(f"FROM `{LEDGER}` WHERE `dataset_id` = %s AND `parquet_sha256` = %s")
    return sql


def _only_reads(served: Served) -> None:
    """Only read statements reached the server, all from the reader, none from the writer."""
    assert served.server.of(WRITER) == []
    assert all(item.user == READER for item in served.server.statements)
    assert all(is_read_only_statement(sql) for sql in _reads(served))
    assert all(
        event in {"connect", "begin", "commit", "close"} for _, event in served.server.events
    )


def _clean(error: BaseException) -> None:
    text = f"{error} {error!r}"
    for secret in SECRETS:
        assert secret not in text, text


@pytest.mark.parametrize("policy", ["remote", "preferred"])
def test_the_copy_is_read_verified_and_equal_to_the_canonical_parquet(
    tmp_path: Path, served: Served, policy: str
) -> None:
    client = _client(tmp_path, served)
    provider = P2 if policy == "remote" else None
    canonical = _canonical(served)
    # load: the rows exactly as the copy returns them, verified.
    loaded = client.load(COUNTS, version=served.version, policy=policy, provider=provider)
    _same(loaded.value, canonical)
    # select: the same verified rows, in their one order.
    selected = client.relational.select(
        COUNTS, version=served.version, policy=policy, provider=provider
    )
    _same(selected.value, ordered(canonical))
    for result in (loaded, selected):
        (record,) = result.records
        assert record.describe() == {
            "schema_version": 2,
            "dataset_id": COUNTS,
            "catalog_sha256": served.version,
            "artifact_sha256": served.base.parquet(COUNTS),
            "content_sha256": table_content(served.base, COUNTS),
            "size_bytes": served.base.size(COUNTS),
            "policy": policy,
            "provider_id": P2,
            "role": "serving",
            "transport": "archive",
            "from_cache": False,
            "verified": True,
            "least_privilege": True,
        }
    # Nothing was cached, P1 was never read, and only reads reached the server: twice the
    # ledger lookup, the column types and one SELECT of the whole table.
    assert not client.cache.path(EntryKind.PARQUET, served.base.parquet(COUNTS)).exists()
    _only_reads(served)
    once = [
        COUNT_TABLES,
        _ledger_lookup(_reads(served)[1]),
        COLUMNS,
        f"SELECT `region`, `year`, `count` FROM `{served.table}`",
    ]
    assert _reads(served) == once * 2


def test_one_changed_cell_is_verification_failed(tmp_path: Path, served: Served) -> None:
    rows = served.server.tables[served.table].rows
    rows[2] = (rows[2][0], rows[2][1], 6)
    client = _client(tmp_path, served)
    with pytest.raises(VerificationFailed, match="canonical content hash") as raised:
        client.relational.select(COUNTS, version=served.version, policy="remote", provider=P2)
    _clean(raised.value)
    # Preferred moves on to the canonical Parquet, never to another copy or version.
    result = client.relational.select(COUNTS, version=served.version, policy="preferred")
    assert result.records[0].provider_id == P1 and result.records[0].role == "canonical"
    _same(result.value, ordered(_canonical(served)))
    _only_reads(served)


def test_a_ledger_with_another_content_hash_is_refused_before_any_row_is_read(
    tmp_path: Path, served: Served
) -> None:
    served.server.set_ledger(0, "content_sha256", "0" * 64)
    client = _client(tmp_path, served)
    with pytest.raises(VerificationFailed, match=r"ledger records the content 0{64}") as raised:
        client.relational.select(COUNTS, version=served.version, policy="remote", provider=P2)
    _clean(raised.value)
    # Only the ledger was read: no column types, no SELECT of the table.
    tables, lookup = _reads(served)
    assert tables == COUNT_TABLES
    _ledger_lookup(lookup)
    _only_reads(served)
