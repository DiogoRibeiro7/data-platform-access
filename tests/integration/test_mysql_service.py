"""Scenario B against a real MySQL server: the service container of the integration job.

The workflow ``.github/workflows/relational-integration.yml`` starts ``mysql:8.4`` on this
machine, creates a writer identity and a reader identity that holds ``SELECT`` only on one
database, and sets ``DATA_PLATFORM_ACCESS_MYSQL_SERVICE=1`` and connectors' ``TIDB_*`` settings
for both roles (TLS off, which connectors allow for this machine only). Without that variable
the test is skipped, so ``pytest -q`` stays offline everywhere else.

Both tables of an example curated archive are published with connectors' own writer path
(``publish``, ``MySQLSink``, ``MySQLVerifier`` as the reader), the reader is shown to be refused
a write by the server itself, and access reads each table under ``remote`` through the target
``tidb:reader``, verified and equal to the canonical Parquet. The network guard allows only the
service's address.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from data_platform_connectors.relational.mysql.client import (
    MySQLClient,
    MySQLError,
    pymysql_connector,
    quote_identifier,
)
from data_platform_connectors.relational.mysql.publication import (
    MySQLSink,
    MySQLVerifier,
    PublicationPlan,
    publish,
)
from data_platform_connectors.relational.tidb.settings import TidbRole, resolve_tidb
from support.curated_archive import COUNTS, DATASETS, build_archive
from support.fake_mysql import place_copies, source_of
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import P1, P2, artifact_key, isolated_providers, table_content

from data_platform_access.cache import CacheConfig
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.relational import ordered
from data_platform_access.router import Router
from data_platform_access.targets import TARGETS_VARIABLE, Targets, target_variable

GATE = "DATA_PLATFORM_ACCESS_MYSQL_SERVICE"
"""Set to ``1`` by the integration job only."""

pytestmark = [
    pytest.mark.mysql_service,
    pytest.mark.skipif(
        os.environ.get(GATE) != "1", reason=f"needs the job's MySQL service ({GATE}=1)"
    ),
]


@pytest.fixture
def guard() -> Iterator[NetworkGuard]:
    with network_guard([os.environ["TIDB_HOST"]]) as active:
        yield active
    assert active.blocked == []


def _same(found: pa.Table, expected: pa.Table) -> None:
    assert found.schema.names == expected.schema.names
    assert found.schema.types == expected.schema.types
    assert found.to_pydict() == expected.to_pydict()


def test_tables_published_to_the_service_are_read_under_remote_as_the_reader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, guard: NetworkGuard
) -> None:
    isolated_providers(monkeypatch)
    environ = dict(os.environ)
    base = build_archive(tmp_path / "work", tmp_path / "archive")
    p1 = tmp_path / "providers" / P1
    for dataset in DATASETS:
        target = p1 / artifact_key(base.parquet(dataset))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((base.archive / artifact_key(base.parquet(dataset))).read_bytes())
    writer = MySQLClient(pymysql_connector(resolve_tidb(TidbRole.WRITER, environ=environ)))
    reader = MySQLClient(
        pymysql_connector(resolve_tidb(TidbRole.READER, environ=environ)), read_only=True
    )
    tables = {}
    try:
        for dataset in DATASETS:
            plan = PublicationPlan.build(source_of(base, dataset))
            receipt = publish(plan, MySQLSink(writer), MySQLVerifier(reader))
            assert receipt.status in {"published", "reused"}
            assert receipt.plan.content_sha256 == table_content(base, dataset)
            tables[dataset] = receipt.table
        # The reader identity holds SELECT only: the server itself refuses its write (the
        # client's statement check is off for this probe only).
        probe = reader.without_statement_check()
        counts = quote_identifier(tables[COUNTS])
        with pytest.raises(MySQLError) as refused:
            probe.execute(
                f"INSERT INTO {counts} (`region`, `year`, `count`) VALUES (%s, %s, %s)",
                ("example", 2030, 1),
            )
        assert refused.value.code == 1142
        probe.close()
    finally:
        writer.close()
        reader.close()
    settings = {
        **environ,
        TARGETS_VARIABLE: f"{P1},{P2}",
        target_variable(P1): f"local:{p1}",
        target_variable(P2): "tidb:reader",
    }
    client = DataClient(
        cache=CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"),
        archive=ArchiveLocation.local(base.archive),
        router=Router(Targets(settings)),
    )
    version = place_copies(base, P1, P2)
    for dataset in DATASETS:
        result = client.relational.select(dataset, version=version, policy="remote", provider=P2)
        canonical = pq.read_table(base.archive / artifact_key(base.parquet(dataset)))
        _same(result.value, ordered(canonical))
        (record,) = result.records
        assert record.role == "serving" and record.provider_id == P2 and record.verified
        assert record.content_sha256 == table_content(base, dataset)
        assert record.least_privilege is True
