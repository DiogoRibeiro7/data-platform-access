"""Article data contracts: exact pins resolved through the shared catalogue, offline as well.

The lab tests these contracts against a catalogue that its ONS curation builds
(``test_research_catalog.py``). Here the catalogue is the lakehouse's v1 fixture, which the
lab's own code produced at the source commit: the manifest and its three Parquet files, copied
to ``tests/fixtures/archive_v1``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_lakehouse.archive.catalogue import (
    ARTIFACT_PREFIX,
    CATALOG_PREFIX,
    MAX_MANIFEST,
    Candidate,
    DataCatalog,
    ResearchDataError,
    canonical,
    publish_catalogue,
    sha256,
)
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.contracts.article import (
    ArticleContract,
    read_contract,
    resolve_contract,
)

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "archive_v1"
IDENTITY = "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
EXAMPLE = Path(__file__).resolve().parents[1] / "docs" / "examples" / "article-data.example.json"


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    """Every test here runs with every socket connection blocked."""
    with network_guard() as guard:
        yield guard


def _archive(tmp_path: Path) -> LocalBlobStore:
    """Publish the fixture catalogue and its tables to a local archive."""
    manifest = json.loads((FIXTURE / CATALOG_PREFIX / f"{IDENTITY}.json").read_bytes())
    candidates = tuple(
        Candidate(table, FIXTURE / ARTIFACT_PREFIX / f"{table['parquet_sha256']}.parquet")
        for table in manifest["tables"]
    )
    archive = LocalBlobStore(tmp_path / "archive")
    result = publish_catalogue(archive, manifest, candidates)
    assert result["catalog_sha256"] == IDENTITY and result["files_published"] == 3
    return archive


def test_article_contract_selects_exact_artifact_and_alias(tmp_path: Path) -> None:
    archive = _archive(tmp_path)
    catalog = DataCatalog(tmp_path / "cache", store=archive)
    (entry,) = catalog.search("unweighted")
    document: dict[str, Any] = {
        "schema_version": 1,
        "article_id": "wage-comparison",
        "datasets": [
            {
                "name": "pay",
                "dataset_id": entry.definition.dataset_id,
                "catalog_sha256": entry.catalog_sha256,
                "parquet_sha256": entry.parquet_sha256,
                "columns": ["pay_year", "median_area_weekly_pay_gbp"],
            }
        ],
    }
    path = tmp_path / "article-data.json"
    path.write_bytes(canonical(document))
    resolved = resolve_contract(catalog, read_contract(path))
    assert resolved["contract_sha256"] == sha256(path.read_bytes())
    # The lab resolves the same contract again through its research-data command, offline
    # (lines 103-105); that command arrives with the lakehouse's generic archive (L4). Here the
    # same offline resolution runs through the catalogue directly.
    offline = DataCatalog(catalog.cache_root)
    with patch(
        "data_platform_lakehouse.archive.catalogue._read",
        side_effect=AssertionError("unexpected archive read"),
    ):
        assert resolve_contract(offline, read_contract(path)) == resolved
    document["datasets"][0]["parquet_sha256"] = "f" * 64
    path.write_bytes(canonical(document))
    with pytest.raises(ResearchDataError, match="differs"):
        resolve_contract(catalog, read_contract(path))
    document["datasets"][0]["catalog_sha256"] = "latest"
    path.write_bytes(canonical(document))
    with pytest.raises(ResearchDataError, match="SHA-256"):
        read_contract(path)


# Added here: the example, and the access SDK's retrieval rules as the copied code keeps them.


def _contract(tmp_path: Path, *names: str) -> tuple[DataCatalog, Path]:
    """A catalogue over the published fixture, and a contract pinning the named tables."""
    catalog = DataCatalog(tmp_path / "cache", store=_archive(tmp_path))
    entries = {entry.definition.dataset_id: entry for entry in catalog.list()}
    document = {
        "schema_version": 1,
        "article_id": "example",
        "datasets": [
            {
                "name": name.split(".")[1],
                "dataset_id": name,
                "catalog_sha256": entries[name].catalog_sha256,
                "parquet_sha256": entries[name].parquet_sha256,
            }
            for name in names
        ],
    }
    path = tmp_path / "article-data.json"
    path.write_bytes(canonical(document))
    return catalog, path


def _files(root: Path) -> list[str]:
    return sorted(path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file())


def test_the_example_contract_is_read_with_the_lakehouse_s_v1_models() -> None:
    """The example pins a v1 table and four of its columns, with placeholder digests."""
    contract = read_contract(EXAMPLE)
    assert isinstance(contract, ArticleContract)
    assert contract.article_id == "housing-affordability"
    assert contract.sha256 == hashlib.sha256(EXAMPLE.read_bytes()).hexdigest()
    ((name, pin),) = ((item.name, item.pin) for item in contract.dependencies)
    assert name == "gdp"
    assert pin.dataset_id == "gdp-resilience.country_economy_year"
    assert pin.catalog_sha256 == pin.parquet_sha256 == "0" * 64
    assert pin.columns == (
        "country_iso3",
        "year",
        "population",
        "real_gdp_per_capita_2015_usd",
    )


def test_offline_a_contract_resolves_from_the_cache_alone(tmp_path: Path) -> None:
    """``offline`` opens no archive: a cached contract resolves, a missing one fails."""
    catalog, path = _contract(tmp_path, "ons-pay.geography_year", "ons-pay.observations")
    contract = read_contract(path)
    online = resolve_contract(catalog, contract)
    with patch(
        "data_platform_lakehouse.archive.catalogue._read",
        side_effect=AssertionError("unexpected archive read"),
    ):
        assert resolve_contract(DataCatalog(catalog.cache_root), contract) == online
        with pytest.raises(ResearchDataError, match=r"^Pinned catalogue is not in the offline"):
            resolve_contract(DataCatalog(tmp_path / "empty"), contract)
    assert not (tmp_path / "empty").exists()


def test_a_table_missing_offline_is_an_error_not_a_fetch(tmp_path: Path) -> None:
    """No silent upstream fallback: a catalogue in the cache does not open the archive."""
    catalog, path = _contract(tmp_path, "ons-pay.geography_year")
    catalog.list()
    assert _files(catalog.cache_root) == [f"{CATALOG_PREFIX}/{IDENTITY}.json"]
    with pytest.raises(ResearchDataError, match=r"^Pinned table is not in the offline cache\.$"):
        resolve_contract(DataCatalog(catalog.cache_root), read_contract(path))


@pytest.mark.parametrize(
    "value", ["latest", "main", "f" * 63, "F" * 64, IDENTITY[:12], f"sha256:{IDENTITY}"]
)
def test_a_catalogue_or_table_is_pinned_by_a_full_sha256(tmp_path: Path, value: str) -> None:
    """No version substitution: anything but a full lowercase SHA-256 is refused when read."""
    for field in ("catalog_sha256", "parquet_sha256"):
        document = {
            "schema_version": 1,
            "article_id": "example",
            "datasets": [
                {
                    "name": "pay",
                    "dataset_id": "ons-pay.geography_year",
                    "catalog_sha256": IDENTITY,
                    "parquet_sha256": "9" * 64,
                    field: value,
                }
            ],
        }
        path = tmp_path / "article-data.json"
        path.write_bytes(canonical(document))
        with pytest.raises(ResearchDataError, match=r"^Expected a complete SHA-256\.$"):
            read_contract(path)


def test_a_pin_another_table_of_the_catalogue_holds_is_refused(tmp_path: Path) -> None:
    """A Parquet pin that disagrees with its catalogue fails; no other version is tried."""
    catalog, path = _contract(tmp_path, "ons-pay.geography_year")
    other = next(
        entry for entry in catalog.list() if entry.definition.dataset_id != "ons-pay.geography_year"
    )
    document = json.loads(path.read_bytes())
    document["datasets"][0]["parquet_sha256"] = other.parquet_sha256
    path.write_bytes(canonical(document))
    with pytest.raises(ResearchDataError, match=r"^Article pin differs from the exact catalogue"):
        resolve_contract(catalog, read_contract(path))
    assert not (catalog.cache_root / ARTIFACT_PREFIX).exists()


def test_a_corrupt_cached_table_fails_closed_and_stays(tmp_path: Path) -> None:
    """Every read is verified, and a corrupt entry is not fetched again or replaced."""
    catalog, path = _contract(tmp_path, "ons-pay.geography_year")
    contract = read_contract(path)
    resolved = resolve_contract(catalog, contract)
    datasets = resolved["datasets"]
    assert isinstance(datasets, dict)
    cached = Path(datasets["geography_year"]["path"])
    assert sha256(cached.read_bytes()) == contract.dependencies[0].pin.parquet_sha256
    cached.write_bytes(b"corrupt")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        resolve_contract(catalog, contract)
    assert cached.read_bytes() == b"corrupt"


def test_a_tampered_archive_table_is_never_cached(tmp_path: Path) -> None:
    catalog, path = _contract(tmp_path, "ons-pay.geography_year")
    contract = read_contract(path)
    pin = contract.dependencies[0].pin
    archived = tmp_path / "archive" / ARTIFACT_PREFIX / f"{pin.parquet_sha256}.parquet"
    archived.write_bytes(archived.read_bytes()[:-1] + b"\x00")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        resolve_contract(catalog, contract)
    assert not (catalog.cache_root / ARTIFACT_PREFIX).exists()


def test_cached_tables_are_linked_into_place_with_no_temporary_file_left(tmp_path: Path) -> None:
    """Writes are atomic: verified bytes are fsynced to a temporary file, then linked."""
    catalog, path = _contract(
        tmp_path, "ons-pay.geography_year", "ons-pay.local_authority_yoy", "ons-pay.observations"
    )
    report = resolve_contract(catalog, read_contract(path))
    datasets = report["datasets"]
    assert isinstance(datasets, dict)
    assert _files(catalog.cache_root) == sorted(
        [f"{CATALOG_PREFIX}/{IDENTITY}.json"]
        + [f"{ARTIFACT_PREFIX}/{item['parquet_sha256']}.parquet" for item in datasets.values()]
    )


def test_a_contract_is_read_within_its_byte_budget_before_it_is_parsed(tmp_path: Path) -> None:
    """Size limits come first: at most 1 MiB of a contract is read."""
    path = tmp_path / "article-data.json"
    path.write_bytes(b"{" + b" " * MAX_MANIFEST)
    with pytest.raises(ResearchDataError, match=r"^File exceeds the configured byte budget\.$"):
        read_contract(path)


@pytest.mark.parametrize(
    ("document", "message"),
    [
        ({"schema_version": 1, "article_id": "a"}, "Invalid article data contract."),
        (
            {"schema_version": 1, "article_id": "a", "datasets": []},
            "An article contract must pin one to 100 datasets.",
        ),
        (
            {"schema_version": 1, "article_id": "a", "datasets": ["pay"]},
            "Invalid or duplicated article dependency alias.",
        ),
    ],
)
def test_errors_are_the_lab_s_and_name_no_location(
    tmp_path: Path, document: dict[str, object], message: str
) -> None:
    """Messages are fixed sentences: no path, URL, credential or query string."""
    path = tmp_path / "secret-token-path.json"
    path.write_bytes(canonical(document))
    with pytest.raises(ResearchDataError) as error:
        read_contract(path)
    assert str(error.value) == message
    assert "secret-token" not in str(error.value)
