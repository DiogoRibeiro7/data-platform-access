"""Scenario F (offline part): one SELECT over pinned datasets, in a locked-down local DuckDB.

A research question joins two curated tables: each local authority's weekly pay against the
median of its geography for the same year. Under ``local`` both tables come from the curated
fixture archive (``tests/fixtures/archive_v1``, the v1 catalogue of the ONS pay example), read
verified through ``client.analytics.query`` as ``load`` reads them, and joined in a fresh
DuckDB connection whose external access is off and whose configuration is locked. The result,
and the record of each input (in the order of the query's aliases), are the expected ones; the
second run reads both from the cache.

Under ``preferred``, one input is a serving copy in another engine: the example catalogue of
``support.curated_archive`` is placed at P1 (canonical, Parquet) and, for one table, at P2 (a
serving copy of rows, read by A7b's fake ``RowReader``, verified against the table's content
hash). The query joins it with the other table, read from P1; under ``remote`` each input names
its provider. The hosted pair (R2 and Neon) is a later, authorised run, and pushdown into a
remote engine (ADR 0007 phase 2) is out of scope.

Nothing leaves the process: every test runs inside the network guard with nothing allowed, and
checks it was active and blocked nothing. The guard cannot see DuckDB's own sockets; DuckDB is
kept off the network by its lock-down (external access disabled), which the query tests
(``tests/test_analytics.py``) check refuses every URL before any request.
"""

from __future__ import annotations

import socket
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from data_platform_core.config.providers import Capability
from support.curated_archive import (
    COUNTS,
    OBSERVATIONS,
    Published,
    Recorded,
    build_archive,
    record_archive,
)
from support.network_guard import NetworkBlocked, NetworkGuard, network_guard
from support.placed_archive import (
    P1,
    P2,
    ROWS_ENGINE,
    ROWS_FORMAT,
    artifact_key,
    isolated_providers,
    location,
    provider_copy,
    publish_placements,
    rows_location,
    table_content,
)
from test_client_serving import FakeRowReader

from data_platform_access import targets as targets_module
from data_platform_access.analytics import DatasetRef
from data_platform_access.cache import CacheConfig
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.content import parquet_rows
from data_platform_access.placements import TablePlacement
from data_platform_access.result import Retrieved
from data_platform_access.router import Health, Router
from data_platform_access.targets import (
    TARGETS_VARIABLE,
    ReaderSpec,
    Targets,
    TargetSetting,
    register_reader,
    target_variable,
)

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "archive_v1"
V1 = "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
"""The fixture archive's v1 catalogue."""
GEOGRAPHY = "ons-pay.geography_year"
AUTHORITIES = "ons-pay.local_authority_yoy"
PINNED = {
    GEOGRAPHY: ("9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970", 2427),
    AUTHORITIES: ("d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d", 2601),
}
"""Each input's Parquet SHA-256 and size, as the catalogue pins them."""
ABOVE_MEDIAN = """
SELECT a.area_code, a.pay_year, a.weekly_pay_gbp,
       g.median_area_weekly_pay_gbp AS median_gbp,
       a.weekly_pay_gbp - g.median_area_weekly_pay_gbp AS above_median_gbp
FROM authorities AS a
JOIN geography AS g ON g.pay_year = a.pay_year AND g.geography = 'Local Authority District'
WHERE a.weekly_pay_gbp IS NOT NULL
ORDER BY a.pay_year, a.area_code
"""
EXPECTED = [
    ("A001", 2022, 100.0, 150.0, -50.0),
    ("B001", 2022, 200.0, 150.0, 50.0),
    ("A001", 2023, 110.0, 110.0, 0.0),
    ("B001", 2024, 220.0, 220.0, 0.0),
    ("A001", 2025, 130.0, 130.0, 0.0),
]
"""The rows the question returns: area, year, weekly pay, the year's median and the gap."""
COUNTS_BY_YEAR = """
SELECT o.year, o.value, sum(c.count) AS count
FROM observations AS o JOIN counts AS c ON c.year = o.year
GROUP BY o.year, o.value ORDER BY o.year
"""
COUNTED = [{"year": 2020, "value": 1.5, "count": 7}, {"year": 2021, "value": None, "count": 5}]
ROWS_SETTING = "example-sql:db.example.invalid/example"
"""P2's target setting: an example engine and an example host that is never contacted."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        with pytest.raises(NetworkBlocked):
            socket.create_connection(("example.invalid", 443), timeout=1)
        assert len(guard.blocked) == 1
        guard.blocked.clear()
        yield guard
    assert guard.blocked == []


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> Recorded:
    return record_archive(monkeypatch)


def _rows(result: Retrieved[Any]) -> list[tuple[object, ...]]:
    return [tuple(row.values()) for row in result.value.to_pylist()]


# Local: two datasets of the fixture archive ------------------------------------------------------


def test_local_joins_two_curated_tables_of_the_fixture_archive(
    tmp_path: Path, recorded: Recorded
) -> None:
    client = DataClient(
        cache=CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"),
        archive=ArchiveLocation.local(FIXTURE),
        policy="local",
    )
    datasets = {
        "authorities": DatasetRef(AUTHORITIES, V1, ("area_code", "pay_year", "weekly_pay_gbp")),
        "geography": DatasetRef(
            GEOGRAPHY, V1, ("geography", "pay_year", "median_area_weekly_pay_gbp")
        ),
    }
    first = client.analytics.query(ABOVE_MEDIAN, datasets=datasets)
    assert first.value.schema.names == [
        "area_code",
        "pay_year",
        "weekly_pay_gbp",
        "median_gbp",
        "above_median_gbp",
    ]
    assert _rows(first) == EXPECTED
    assert [record.describe() for record in first.records] == [
        {
            "schema_version": 1,
            "dataset_id": dataset,
            "catalog_sha256": V1,
            "artifact_sha256": PINNED[dataset][0],
            "size_bytes": PINNED[dataset][1],
            "policy": "local",
            "provider_id": "local",
            "role": "canonical",
            "transport": "archive",
            "from_cache": False,
            "verified": True,
            "least_privilege": None,
        }
        for dataset in (AUTHORITIES, GEOGRAPHY)
    ]
    assert sorted(key for key in recorded.reads if key.startswith("parquet/")) == sorted(
        f"parquet/v1/{sha256}.parquet" for sha256, _ in PINNED.values()
    )
    # The second run is served by the cache: the same rows, nothing read from the archive.
    reads = len(recorded.reads)
    second = client.analytics.query(ABOVE_MEDIAN, datasets=datasets)
    assert second.value.equals(first.value)
    assert [(record.transport, record.from_cache) for record in second.records] == [
        ("cache", True),
        ("cache", True),
    ]
    assert recorded.reads[reads:] == []


# Preferred: one input through a serving copy -----------------------------------------------------


@dataclass(frozen=True)
class Placed:
    base: Published
    version: str
    """COUNTS at P1 (canonical) and P2 (rows); OBSERVATIONS at P1 only."""
    p1: Path
    rows: dict[str, tuple[tuple[str, ...], tuple[tuple[object, ...], ...]]]


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Placed:
    root = tmp_path_factory.mktemp("scenario-f")
    base = build_archive(root / "work", root / "archive")
    p1 = provider_copy(base, root / "providers" / P1)
    counts, observations = base.parquet(COUNTS), base.parquet(OBSERVATIONS)
    content = table_content(base, COUNTS)
    tables = [
        TablePlacement(COUNTS, counts, (location(P1, counts), rows_location(P2, content)), content),
        TablePlacement(
            OBSERVATIONS,
            observations,
            (location(P1, observations),),
            table_content(base, OBSERVATIONS),
        ),
    ]
    version = publish_placements(base, tables)
    rows = {COUNTS: parquet_rows(base.archive / artifact_key(counts))}
    return Placed(base, version, p1, rows)


@pytest.fixture
def reader(monkeypatch: pytest.MonkeyPatch, placed: Placed) -> FakeRowReader:
    """A7b's fake RowReader, registered for the example engine and format."""
    isolated_providers(monkeypatch)
    monkeypatch.setattr(targets_module, "_readers", dict(targets_module._readers))
    tables: dict[str, tuple[Sequence[str], Sequence[Sequence[object]]]] = {
        dataset: (names, [list(row) for row in rows])
        for dataset, (names, rows) in placed.rows.items()
    }
    fake = FakeRowReader(tables)

    def factory(
        setting: TargetSetting, environ: Mapping[str, str], require_least_privilege: bool
    ) -> object:
        return fake

    register_reader(ReaderSpec(ROWS_ENGINE, ROWS_FORMAT, Capability.RELATIONAL_SQL, factory))
    return fake


def _placed_client(root: Path, placed: Placed) -> DataClient:
    settings = {
        TARGETS_VARIABLE: f"{P1},{P2}",
        target_variable(P1): f"local:{placed.p1}",
        target_variable(P2): ROWS_SETTING,
    }
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(placed.base.archive),
        router=Router(Targets(settings), health={P2: Health.HEALTHY}),
    )


def test_preferred_joins_a_serving_copy_with_a_canonical_table(
    tmp_path: Path, placed: Placed, reader: FakeRowReader
) -> None:
    client = _placed_client(tmp_path, placed)
    datasets = {
        "observations": DatasetRef(OBSERVATIONS, placed.version),
        "counts": DatasetRef(COUNTS, placed.version),
    }
    result = client.analytics.query(COUNTS_BY_YEAR, datasets=datasets, policy="preferred")
    assert result.value.to_pylist() == COUNTED
    observations, counts = (record.describe() for record in result.records)
    assert observations == {
        "schema_version": 1,
        "dataset_id": OBSERVATIONS,
        "catalog_sha256": placed.version,
        "artifact_sha256": placed.base.parquet(OBSERVATIONS),
        "size_bytes": placed.base.size(OBSERVATIONS),
        "policy": "preferred",
        "provider_id": P1,
        "role": "canonical",
        "transport": "archive",
        "from_cache": False,
        "verified": True,
        "least_privilege": None,
    }
    assert counts == {
        "schema_version": 2,
        "dataset_id": COUNTS,
        "catalog_sha256": placed.version,
        "artifact_sha256": placed.base.parquet(COUNTS),
        "content_sha256": table_content(placed.base, COUNTS),
        "size_bytes": placed.base.size(COUNTS),
        "policy": "preferred",
        "provider_id": P2,
        "role": "serving",
        "transport": "archive",
        "from_cache": False,
        "verified": True,
        "least_privilege": True,
    }
    assert [(provider, kind) for provider, kind, _ in reader.calls] == [(P2, "example-sql")]


def test_remote_reads_each_input_from_the_location_it_names(
    tmp_path: Path, placed: Placed, reader: FakeRowReader
) -> None:
    client = _placed_client(tmp_path, placed)
    datasets = {
        "observations": DatasetRef(OBSERVATIONS, placed.version, provider=P1),
        "counts": DatasetRef(COUNTS, placed.version, provider=P2),
    }
    result = client.analytics.query(COUNTS_BY_YEAR, datasets=datasets, policy="remote")
    assert result.value.to_pylist() == COUNTED
    assert [(record.provider_id, record.role, record.policy) for record in result.records] == [
        (P1, "canonical", "remote"),
        (P2, "serving", "remote"),
    ]
    assert len(reader.calls) == 1
