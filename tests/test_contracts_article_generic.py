"""Article contracts over the generic (v2) archive, and the client's ``resolve_contract``.

The first test is the article part of the lab's ``python/tests/test_generic_archive.py``
(``test_publish_and_resolve_generic_with_existing_catalogue``, lines 134-157), which A3 left
for A4 because it needs the v2 manifest parser of the lakehouse's generic archive. The archive
is ``tests/support/curated_archive.py``'s, built by the lakehouse's own code; the lab's test
publishes the same ``example.observations`` table next to its legacy v1 fixture. Then the
client's ``resolve_contract``: every pinned table verified into the cache from the one archive,
the lab's report over that cache, offline afterwards with no store constructed, and the checks
made before any table is fetched (the pin against its catalogue, the columns, the budget).
Every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_lakehouse.archive.catalogue import (
    DataCatalog,
    DatasetPin,
    ResearchDataError,
    canonical,
    sha256,
)
from support.curated_archive import (
    COUNTS,
    OBSERVATIONS,
    Published,
    Recorded,
    build_archive,
    record_archive,
)
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.contracts.article import read_contract, resolve_contract
from data_platform_access.errors import NotInCache, PolicyRefused, ResolutionError
from data_platform_access.policy import Policy


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Published:
    root = tmp_path_factory.mktemp("article-generic")
    return build_archive(root / "work", root / "archive")


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    """The network guard allows nothing, and nothing tries to pass it."""
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> Recorded:
    return record_archive(monkeypatch)


def _dependency(published: Published, dataset: str, **fields: Any) -> dict[str, Any]:
    return {
        "name": dataset.split(".")[1],
        "dataset_id": dataset,
        "catalog_sha256": published.catalog_sha256,
        "parquet_sha256": published.parquet(dataset),
        **fields,
    }


def _article(path: Path, *dependencies: dict[str, Any]) -> Path:
    document = {"schema_version": 1, "article_id": "generic-example", "datasets": [*dependencies]}
    path.write_bytes(canonical(document))
    return path


def _client(
    root: Path, published: Published, policy: str = "canonical", **limits: Any
) -> DataClient:
    config = CacheConfig(
        raw_dir=root / "cache" / "raw", curated_dir=root / "cache" / "curated", **limits
    )
    return DataClient(cache=config, archive=ArchiveLocation.local(published.archive), policy=policy)


def _catalogue_key(published: Published) -> str:
    return f"catalog/v2/{published.catalog_sha256}.json"


def _table_key(published: Published, dataset: str) -> str:
    return f"parquet/v1/{published.parquet(dataset)}.parquet"


# The lab's article part ---------------------------------------------------------------------


def test_an_article_contract_pinning_a_generic_table_resolves_offline(
    tmp_path: Path, published: Published
) -> None:
    # The lab's lines 125-133, which put the pinned table into the reader's cache.
    catalog = DataCatalog(tmp_path / "reader-cache", store=LocalBlobStore(published.archive))
    (entry,) = catalog.search("example.observations")
    assert entry.rows == 2
    pin = entry.pin(("year",))
    resolved = catalog.load(pin)
    assert sha256(resolved.path.read_bytes()) == pin.parquet_sha256
    # Lines 134-157, with every archive read failing: the resolution is offline.
    article = tmp_path / "article-data.json"
    article.write_bytes(
        canonical(
            {
                "schema_version": 1,
                "article_id": "generic-example",
                "datasets": [
                    {
                        "name": "example",
                        "dataset_id": pin.dataset_id,
                        "catalog_sha256": pin.catalog_sha256,
                        "parquet_sha256": pin.parquet_sha256,
                        "columns": ["year"],
                    }
                ],
            }
        )
    )
    offline = DataCatalog(catalog.cache_root)
    with patch(
        "data_platform_lakehouse.archive.catalogue._read",
        side_effect=AssertionError("unexpected archive read"),
    ):
        report = resolve_contract(offline, read_contract(article))
        assert "example" in report["datasets"]  # type: ignore[operator]
        invalid = DatasetPin(pin.dataset_id, pin.catalog_sha256, pin.parquet_sha256, ("missing",))
        with pytest.raises(ResearchDataError, match="column selection"):
            offline.load(invalid)


# The client ---------------------------------------------------------------------------------


def test_resolve_contract_verifies_each_table_into_the_cache_then_resolves_offline(
    tmp_path: Path, published: Published, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded = record_archive(monkeypatch)
    article = _article(
        tmp_path / "article-data.json",
        _dependency(published, OBSERVATIONS, columns=["year"]),
        _dependency(published, COUNTS),
    )
    client = _client(tmp_path, published)
    result = client.resolve_contract(article)
    # The catalogue once, then each table once, from the one archive; nothing else.
    assert recorded.reads == [
        _catalogue_key(published),
        _table_key(published, OBSERVATIONS),
        _table_key(published, COUNTS),
    ]
    report = result.value
    assert report["contract_sha256"] == sha256(article.read_bytes())
    # The value is the lab's report, over the cache the client verified.
    lab = DataCatalog(client.cache.root(EntryKind.PARQUET))
    assert report == resolve_contract(lab, read_contract(article))
    assert list(report["datasets"]) == ["observations", "counts"]  # type: ignore[call-overload]
    assert [
        (record.dataset_id, record.artifact_sha256, record.transport, record.from_cache)
        for record in result.records
    ] == [
        (OBSERVATIONS, published.parquet(OBSERVATIONS), "archive", False),
        (COUNTS, published.parquet(COUNTS), "archive", False),
    ]
    assert all(record.verified and record.policy is Policy.CANONICAL for record in result.records)
    # Offline, the same report from the cache alone; no store is constructed.
    again = record_archive(monkeypatch)
    offline = _client(tmp_path, published, policy="offline").resolve_contract(article)
    assert offline.value == report
    assert [(record.transport, record.policy) for record in offline.records] == [
        ("cache", Policy.OFFLINE)
    ] * 2
    assert again.stores == [] and again.reads == [] and again.listings == []


def test_resolve_contract_offline_from_an_empty_cache_is_not_in_cache(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    article = _article(tmp_path / "article-data.json", _dependency(published, OBSERVATIONS))
    client = _client(tmp_path, published, policy="offline")
    with pytest.raises(NotInCache):
        client.resolve_contract(article)
    assert recorded.stores == [] and recorded.reads == []
    assert not (tmp_path / "cache").exists()


def test_a_pin_that_disagrees_with_its_catalogue_fails_and_nothing_is_substituted(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    # Another table's Parquet identity: a real artifact of the archive, not this table's.
    other = published.parquet(COUNTS)
    article = _article(
        tmp_path / "article-data.json", _dependency(published, OBSERVATIONS, parquet_sha256=other)
    )
    client = _client(tmp_path, published)
    with pytest.raises(ResolutionError, match="the pin disagrees with its catalogue") as raised:
        client.resolve_contract(article)
    assert "No table was fetched" in str(raised.value)
    assert recorded.reads == [_catalogue_key(published)]
    assert not (tmp_path / "cache" / "curated" / "parquet").exists()


def test_a_column_the_table_does_not_have_fails_before_any_table_is_fetched(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    article = _article(
        tmp_path / "article-data.json",
        _dependency(published, COUNTS),
        _dependency(published, OBSERVATIONS, columns=["year", "region"]),
    )
    client = _client(tmp_path, published)
    with pytest.raises(ResolutionError, match="has no column 'region'; nothing was fetched"):
        client.resolve_contract(article)
    assert recorded.reads == [_catalogue_key(published)]


def test_the_tables_of_a_contract_are_checked_against_the_budget_together(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    article = _article(
        tmp_path / "article-data.json",
        _dependency(published, OBSERVATIONS),
        _dependency(published, COUNTS),
    )
    catalogue = (published.archive / _catalogue_key(published)).stat().st_size
    budget = catalogue + published.size(OBSERVATIONS) + published.size(COUNTS) - 1
    client = _client(tmp_path, published, max_total_bytes=budget)
    with pytest.raises(PolicyRefused, match="budget; no table was fetched"):
        client.resolve_contract(article)
    assert recorded.reads == [_catalogue_key(published)]
    # Each table alone fits.
    for dataset in (OBSERVATIONS, COUNTS):
        alone = _client(tmp_path / dataset, published, max_total_bytes=budget)
        assert alone.load(dataset, version=published.catalog_sha256).records[0].verified


def test_a_table_over_the_cache_s_limit_fails_before_any_table_is_fetched(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    article = _article(
        tmp_path / "article-data.json",
        _dependency(published, COUNTS),
        _dependency(published, OBSERVATIONS),
    )
    limit = max(published.size(COUNTS), published.size(OBSERVATIONS)) - 1
    client = _client(tmp_path, published, max_artifact_bytes=limit)
    with pytest.raises(PolicyRefused, match="limit for parquet entries; no table was fetched"):
        client.resolve_contract(article)
    assert recorded.reads == [_catalogue_key(published)]


@pytest.mark.parametrize(
    "change",
    [
        {"catalog_sha256": "latest"},
        {"parquet_sha256": "F" * 64},
        {"dataset_id": ""},
        {"unexpected": True},
    ],
)
def test_a_contract_that_is_not_valid_is_refused_before_anything_is_read(
    tmp_path: Path, published: Published, recorded: Recorded, change: dict[str, Any]
) -> None:
    article = _article(
        tmp_path / "article-data.json", _dependency(published, OBSERVATIONS, **change)
    )
    client = _client(tmp_path, published)
    with pytest.raises(ResolutionError, match="not a valid article-data-v1 contract"):
        client.resolve_contract(article)
    assert recorded.stores == [] and recorded.reads == []


def test_a_contract_that_cannot_be_read_is_refused_before_anything_is_read(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published)
    with pytest.raises(ResolutionError, match="could not be read"):
        client.resolve_contract(tmp_path / "missing.json")
    with pytest.raises(TypeError, match="is a path"):
        client.resolve_contract(b"article-data.json")  # type: ignore[arg-type]
    assert recorded.stores == [] and recorded.reads == []
