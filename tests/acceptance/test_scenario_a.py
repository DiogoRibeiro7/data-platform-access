"""Scenario A: canonical retrieval of a curated table, then offline from the verified cache.

A research project discovers a curated table, pins its version (the catalogue's full SHA-256,
which fixes the table's Parquet SHA-256), loads it as Arrow through the curated archive, and
loads it again offline. The archive is built here by the lakehouse's own code: a synthetic
generic Silver batch of two example tables, curated by DuckDB and published as a v2 catalogue
into a ``LocalBlobStore`` (``tests/support/curated_archive.py``). Nothing is real data, and no
identity is frozen: the SHA-256s are DuckDB's bytes'. Every test runs inside the network guard
with nothing allowed.

The steps: (1) the archive is published; (2) ``canonical`` from an empty cache discovers the
tables (``list``, ``search``), their versions and descriptions, and loads both: one archive
read per artifact, verified, Arrow returned; (3) again, every read is a cache hit, with no
archive read and no store constructed; (4) ``offline``, with every socket blocked, loads the
same tables from the cache alone; (5) ``offline`` with an empty cache is ``NotInCache``, with
no store constructed; (6) a corrupt cache entry fails closed, is neither fetched again nor
deleted, and after ``cache.invalidate`` ``canonical`` fetches it again; (7) a wrong version
(another SHA-256, a prefix, a name) fails, and nothing is substituted.

Then the same retrieval from the R2 archive, through connectors' ``S3BlobStore`` and its
``curated-read`` role, against an in-memory S3 client: bounded GETs, one location, the
least-privilege flag, sanitised errors.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from support.curated_archive import (
    COUNTS,
    DATASETS,
    OBSERVATIONS,
    PUBLISHER_SETTINGS,
    READ_SETTINGS,
    Published,
    R2Built,
    Recorded,
    ServiceError,
    build_archive,
    record_archive,
    record_r2,
)
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import (
    NotInCache,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.policy import Policy
from data_platform_access.result import Retrieved

GOLDEN = Path(__file__).resolve().parents[1] / "golden" / "scenario-a-v1.json"


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Published:
    """Step 1: the lakehouse curates and publishes a v2 catalogue into a local archive."""
    root = tmp_path_factory.mktemp("scenario-a")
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


def _config(root: Path) -> CacheConfig:
    return CacheConfig(raw_dir=root / "cache" / "raw", curated_dir=root / "cache" / "curated")


def _client(root: Path, published: Published, policy: str = "canonical") -> DataClient:
    archive = ArchiveLocation.local(published.archive)
    return DataClient(cache=_config(root), archive=archive, policy=policy)


def _archive_path(published: Published, dataset: str) -> Path:
    return published.archive / f"parquet/v1/{published.parquet(dataset)}.parquet"


def _canonical_run(client: DataClient, published: Published) -> dict[str, Retrieved[Any]]:
    """Step 2's discovery and loads; returns each table's result."""
    found = client.list()
    assert [(item.dataset_id, item.version) for item in found] == [
        (dataset, published.catalog_sha256) for dataset in DATASETS
    ]
    # Every term must appear: both tables are "Example annual observations", and only one has a
    # DOUBLE column.
    (hit,) = client.search("observations double")
    assert hit.dataset_id == OBSERVATIONS
    (version,) = client.versions(OBSERVATIONS)
    assert version.version == published.catalog_sha256
    assert version.artifact_sha256 == published.parquet(OBSERVATIONS)
    description = client.describe(OBSERVATIONS, version=version.version)
    assert description == published.tables[OBSERVATIONS]
    return {dataset: client.load(dataset, version=version.version) for dataset in DATASETS}


# Step 2 --------------------------------------------------------------------------------------


def test_step_2_canonical_discovers_and_loads_with_one_archive_read_per_artifact(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published)
    results = _canonical_run(client, published)
    # Each discovery call (list, search, versions) listed the three catalogue namespaces; the
    # one catalogue was read once, by the first, and each table once, on its load. Nothing was
    # read twice.
    assert recorded.listings == ["catalog/v1/", "catalog/v2/", "catalog/v3/"] * 3
    assert recorded.reads == published.object_keys()
    for dataset, result in results.items():
        record = result.records[0]
        assert (record.transport, record.from_cache, record.verified) == ("archive", False, True)
        assert record.catalog_sha256 == published.catalog_sha256
        assert record.artifact_sha256 == published.parquet(dataset)
        assert record.size_bytes == published.size(dataset)
        assert record.policy is Policy.CANONICAL and record.provider_id == "local"
        cached = client.cache.path(EntryKind.PARQUET, published.parquet(dataset))
        assert hashlib.sha256(cached.read_bytes()).hexdigest() == published.parquet(dataset)
        assert result.value.equals(pq.read_table(_archive_path(published, dataset)))
    assert results[OBSERVATIONS].value.to_pylist() == [
        {"year": 2020, "value": 1.5},
        {"year": 2021, "value": None},
    ]
    assert client.cache.verify().ok and client.cache.usage().temporary_files == 0


# Step 3 --------------------------------------------------------------------------------------


def test_step_3_again_every_read_is_a_cache_hit_and_no_store_is_constructed(
    tmp_path: Path, published: Published, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _canonical_run(_client(tmp_path, published), published)
    recorded = record_archive(monkeypatch)
    client = _client(tmp_path, published)
    version = published.catalog_sha256
    assert client.describe(OBSERVATIONS, version=version) == published.tables[OBSERVATIONS]
    for dataset in DATASETS:
        again = client.load(dataset, version=version)
        record = again.records[0]
        assert (record.transport, record.from_cache, record.provider_id) == ("cache", True, "local")
        assert record.least_privilege is None
        assert again.value.equals(first[dataset].value)
    assert recorded.stores == [] and recorded.reads == [] and recorded.listings == []
    assert client.cache.stats.misses == 0 and client.cache.stats.bytes_fetched == 0


# Step 4 --------------------------------------------------------------------------------------


def test_step_4_offline_with_every_socket_blocked_loads_the_same_table_from_the_cache(
    tmp_path: Path, published: Published, monkeypatch: pytest.MonkeyPatch, _offline: NetworkGuard
) -> None:
    first = _canonical_run(_client(tmp_path, published), published)
    recorded = record_archive(monkeypatch)
    # The archive is configured, but offline never constructs it.
    client = _client(tmp_path, published, policy="offline")
    found = client.list()
    assert {item.dataset_id for item in found} == set(DATASETS)
    assert client.search("example.counts")[0].dataset_id == COUNTS
    (version,) = client.versions(OBSERVATIONS)
    for dataset in DATASETS:
        offline = client.load(dataset, version=version.version)
        assert offline.value.equals(first[dataset].value)
        assert offline.records[0].policy is Policy.OFFLINE and offline.records[0].from_cache
        streamed = list(client.stream(dataset, version=version.version).value)
        assert sum(batch.num_rows for batch in streamed) == first[dataset].value.num_rows
    assert recorded.stores == [] and recorded.reads == [] and recorded.listings == []
    assert _offline.blocked == []


# Step 5 --------------------------------------------------------------------------------------


def test_step_5_offline_with_an_empty_cache_is_not_in_cache_and_constructs_no_store(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published, policy="offline")
    assert client.list() == () and client.versions(OBSERVATIONS) == ()
    for dataset in DATASETS:
        with pytest.raises(NotInCache) as raised:
            client.load(dataset, version=published.catalog_sha256)
        assert raised.value.policy == "offline"
        assert "offline policy reads nothing else" in str(raised.value)
    assert recorded.stores == [] and recorded.reads == []
    assert not (tmp_path / "cache").exists()


# Step 6 --------------------------------------------------------------------------------------


def test_step_6_a_corrupt_cache_entry_fails_closed_until_it_is_invalidated(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published)
    first = _canonical_run(client, published)
    reads = list(recorded.reads)
    parquet = published.parquet(OBSERVATIONS)
    path = client.cache.path(EntryKind.PARQUET, parquet)
    corrupt = bytearray(path.read_bytes())
    corrupt[-20] ^= 0xFF
    path.write_bytes(bytes(corrupt))
    for policy in ("canonical", "offline"):
        with pytest.raises(VerificationFailed, match="left in place, not fetched again"):
            client.load(OBSERVATIONS, version=published.catalog_sha256, policy=policy)
    # Not fetched again, not deleted, not replaced; the other table still loads.
    assert recorded.reads == reads and path.read_bytes() == bytes(corrupt)
    assert client.load(COUNTS, version=published.catalog_sha256).records[0].from_cache
    report = client.cache.verify()
    assert [(check.sha256, check.status.value) for check in report.failures] == [
        (parquet, "corrupt")
    ]
    assert client.cache.invalidate(parquet) is True and not path.exists()
    again = client.load(OBSERVATIONS, version=published.catalog_sha256)
    assert recorded.reads[len(reads) :] == [f"parquet/v1/{parquet}.parquet"]
    assert again.records[0].transport == "archive"
    assert again.value.equals(first[OBSERVATIONS].value)
    assert path.read_bytes() == _archive_path(published, OBSERVATIONS).read_bytes()


# Step 7 --------------------------------------------------------------------------------------


def test_step_7_a_wrong_version_fails_and_nothing_is_substituted(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, published)
    version = published.catalog_sha256
    for wrong in (version[:16], version[:-1], version.upper(), "latest", f"{version}\n"):
        with pytest.raises(ResolutionError, match="the catalogue's full lowercase SHA-256"):
            client.load(OBSERVATIONS, version=wrong)
    assert recorded.stores == [] and recorded.reads == []
    # Another SHA-256: here the table's own Parquet identity, which names no catalogue.
    other = published.parquet(OBSERVATIONS)
    with pytest.raises(ResolutionError, match="no other location is tried"):
        client.load(OBSERVATIONS, version=other)
    assert recorded.reads == [f"catalog/v2/{other}.json"]
    # The cache holds nothing for it, and the published version is untouched by the attempt.
    assert not (tmp_path / "cache" / "curated" / "parquet").exists()
    assert client.load(OBSERVATIONS, version=version).records[0].catalog_sha256 == version


# The R2 archive ---------------------------------------------------------------------------------


@pytest.fixture
def r2(monkeypatch: pytest.MonkeyPatch, published: Published) -> R2Built:
    return record_r2(monkeypatch, published.archive)


def _r2_client(root: Path, settings: dict[str, str], **options: Any) -> DataClient:
    return DataClient(cache=_config(root), archive=ArchiveLocation.r2(settings=settings), **options)


def test_scenario_a_over_r2_with_bounded_gets_then_offline(
    tmp_path: Path, published: Published, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, READ_SETTINGS)
    results = _canonical_run(client, published)
    # One adapter per call that needed the archive: list, search and versions, which list it,
    # and the two loads; describe read the catalogue list had cached.
    assert len(r2.adapters) == 5
    assert r2.lists == [f"research/curated/catalog/v{number}" for number in (1, 2, 3)] * 3
    assert r2.gets == [f"research/curated/{key}" for key in published.object_keys()]
    for body, key in zip(r2.bodies, published.object_keys(), strict=True):
        # Each GET returned its object and no more, in bounded reads, and was closed.
        assert body.returned == (published.archive / key).stat().st_size
        assert all(0 < size <= 1024 * 1024 for size in body.requested) and body.closed
    for result in results.values():
        record = result.records[0]
        assert (record.provider_id, record.least_privilege) == ("cloudflare-r2", True)
    offline = _r2_client(tmp_path, READ_SETTINGS, policy="offline")
    gets = list(r2.gets)
    for dataset in DATASETS:
        assert offline.load(dataset, version=published.catalog_sha256).value.equals(
            results[dataset].value
        )
    assert r2.gets == gets


def test_scenario_a_over_r2_refuses_a_broader_credential_when_least_privilege_is_required(
    tmp_path: Path, published: Published, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, PUBLISHER_SETTINGS, require_least_privilege=True)
    with pytest.raises(PolicyRefused, match="least privilege is required"):
        client.load(OBSERVATIONS, version=published.catalog_sha256)
    assert r2.adapters == [] and r2.gets == []
    broader = _r2_client(tmp_path, PUBLISHER_SETTINGS)
    result = broader.load(OBSERVATIONS, version=published.catalog_sha256)
    assert result.records[0].least_privilege is False


def test_scenario_a_over_r2_fails_once_with_a_sanitised_error(
    tmp_path: Path, published: Published, r2: R2Built
) -> None:
    key = f"parquet/v1/{published.parquet(OBSERVATIONS)}.parquet"
    secret = READ_SETTINGS["DPL_CURATED_READ_SECRET_ACCESS_KEY"]
    r2.errors[key] = ServiceError(
        "SlowDown",
        f"https://example-bucket.example.org/{key}?X-Amz-Signature=feed&X-Amz-Credential={secret}",
    )
    client = _r2_client(tmp_path, READ_SETTINGS)
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        client.load(OBSERVATIONS, version=published.catalog_sha256)
    assert "X-Amz" not in str(raised.value) and secret not in str(raised.value)
    assert r2.gets.count(f"research/curated/{key}") == 1


# The results, frozen ----------------------------------------------------------------------------


def _symbolic(value: object, published: Published) -> object:
    """Replace the DuckDB-dependent identities and sizes with names, so the file is stable."""
    names = {published.catalog_sha256: "<catalogue>"}
    for dataset in DATASETS:
        names[published.parquet(dataset)] = f"<{dataset} parquet>"
    sizes = {published.size(dataset): f"<{dataset} size>" for dataset in DATASETS}
    if isinstance(value, dict):
        return {
            key: sizes.get(item, item)
            if key == "size_bytes" and isinstance(item, int)
            else _symbolic(item, published)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_symbolic(item, published) for item in value]
    return names.get(value, value) if isinstance(value, str) else value


def golden_records(root: Path, published: Published, monkeypatch: pytest.MonkeyPatch) -> str:
    """The metadata of steps 2 to 4 and of the R2 archive, as the golden file holds it."""
    version = published.catalog_sha256
    steps: list[tuple[str, Retrieved[Any]]] = []
    local = _client(root / "local", published)
    for dataset in DATASETS:
        steps.append(
            (f"step 2: {dataset}, canonical, empty cache", local.load(dataset, version=version))
        )
    for dataset in DATASETS:
        steps.append(
            (f"step 3: {dataset}, canonical, cached", local.load(dataset, version=version))
        )
    offline = _client(root / "local", published, policy="offline")
    for dataset in DATASETS:
        steps.append((f"step 4: {dataset}, offline", offline.load(dataset, version=version)))
    record_r2(monkeypatch, published.archive)
    for name, settings in (
        ("read-only pair", READ_SETTINGS),
        ("publisher pair", PUBLISHER_SETTINGS),
    ):
        client = _r2_client(root / name, settings)
        result = client.load(OBSERVATIONS, version=version)
        steps.append((f"r2, {name}: {OBSERVATIONS}, canonical, empty cache", result))
    records = [{"step": step, **result.describe()} for step, result in steps]
    return json.dumps(_symbolic(records, published), indent=2) + "\n"


def test_the_metadata_of_each_step_matches_the_golden_file(
    tmp_path: Path, published: Published, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = golden_records(tmp_path, published, monkeypatch)
    assert GOLDEN.read_bytes() == expected.encode("utf-8")
