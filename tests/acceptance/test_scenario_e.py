"""Scenario E: selected partitions of a partitioned table, verified, as one Arrow table.

A research project reads only some partitions of a large curated table. The archive is built
here by the lakehouse's own code: a synthetic example table of six rows with an integer
partition column (``year``: 2020, 2021 and 2022), curated by DuckDB, cut into one shard per
year by ``archive.partitioned.prepare_partitioned`` and published as a v3 catalogue by
``publish_partitioned`` into a ``LocalBlobStore`` (``tests/support/curated_archive.py``).
Nothing is real data, and no identity is frozen: the SHA-256s are DuckDB's bytes'. Every test
runs inside the network guard with nothing allowed.

The steps: (1) the archive is published; (2) ``canonical`` from an empty cache discovers the
table and its partition set, and reads 2020 and 2022: one archive read per selected shard and
none for 2021, every shard verified, and exactly those partitions' rows returned as Arrow;
(3) again, every read is a cache hit and no store is constructed; (4) ``offline``, with every
socket blocked, reads the same partitions from the cache alone, while 2021, never read, is
``NotInCache`` with no store constructed; (5) a shard whose bytes changed in the archive fails
verification: nothing of it is cached, nothing is returned and no other location is tried;
(6) a wrong version, an unknown partition set and an unknown value each fail before any shard
is fetched.

Then the same read from the R2 archive, through connectors' ``S3BlobStore`` and its
``curated-read`` role, against an in-memory S3 client: one bounded GET per selected shard.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from support.curated_archive import (
    MEASUREMENT_ROWS,
    MEASUREMENTS,
    READ_SETTINGS,
    PublishedPartitions,
    R2Built,
    Recorded,
    build_partitioned,
    record_archive,
    record_r2,
)
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import NotInCache, ResolutionError, VerificationFailed
from data_platform_access.policy import Policy
from data_platform_access.result import Retrieved

GOLDEN = Path(__file__).resolve().parents[1] / "golden" / "scenario-e-v1.json"
SELECTED = (2020, 2022)
"""The partitions the project reads; 2021 is never read."""
UNSELECTED = 2021


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> PublishedPartitions:
    """Step 1: the lakehouse curates, partitions and publishes a v3 catalogue locally."""
    root = tmp_path_factory.mktemp("scenario-e")
    built = build_partitioned(root / "work", root / "archive")
    assert [shard.value for shard in built.shards] == [2020, 2021, 2022]
    return built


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


def _client(root: Path, archive: Path, policy: str = "canonical") -> DataClient:
    return DataClient(cache=_config(root), archive=ArchiveLocation.local(archive), policy=policy)


def _read(
    client: DataClient, published: PublishedPartitions, values: tuple[int, ...] = SELECTED
) -> Retrieved[Any]:
    return client.tables.partitions(
        MEASUREMENTS,
        version=published.catalog_sha256,
        partition_set=published.partition_set,
        values=values,
    )


def _expected(published: PublishedPartitions) -> Any:
    """The selected shards, read from the archive directly and concatenated in year order."""
    return pa.concat_tables(
        [pq.read_table(published.shard_path(shard)) for shard in published.selected(*SELECTED)]
    )


def _canonical_run(client: DataClient, published: PublishedPartitions) -> Retrieved[Any]:
    """Step 2's discovery and read; returns the result."""
    (found,) = client.list()
    assert (found.dataset_id, found.version) == (MEASUREMENTS, published.catalog_sha256)
    assert found.partition_set == published.partition_set
    assert (found.partition_column, found.partition_values) == ("year", (2020, 2021, 2022))
    assert found.describe() == published.table
    (version,) = client.versions(MEASUREMENTS)
    assert version.partition_set is not None
    return client.tables.partitions(
        MEASUREMENTS,
        version=version.version,
        partition_set=version.partition_set,
        values=[2020, 2022],
    )


# Step 2 --------------------------------------------------------------------------------------


def test_step_2_canonical_reads_only_the_selected_partitions_one_archive_read_per_shard(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    result = _canonical_run(client, published)
    # Discovery listed the three catalogue namespaces twice and read the catalogue once; the
    # read then fetched one shard per selected value, and nothing of 2021.
    assert recorded.listings == ["catalog/v1/", "catalog/v2/", "catalog/v3/"] * 2
    assert recorded.reads == [published.catalogue_key, *published.shard_keys(*SELECTED)]
    assert not set(published.shard_keys(UNSELECTED)) & set(recorded.reads)
    assert len(result.records) == len(SELECTED)
    for record, shard in zip(result.records, published.selected(*SELECTED), strict=True):
        assert (record.transport, record.from_cache, record.verified) == ("archive", False, True)
        assert (record.catalog_sha256, record.artifact_sha256) == (
            published.catalog_sha256,
            shard.sha256,
        )
        assert record.size_bytes == shard.size_bytes and record.policy is Policy.CANONICAL
        cached = client.cache.path(EntryKind.PARQUET, shard.sha256)
        assert hashlib.sha256(cached.read_bytes()).hexdigest() == shard.sha256
    assert result.value.equals(_expected(published))
    assert result.value.to_pylist() == [row for row in MEASUREMENT_ROWS if row["year"] != 2021]
    assert client.cache.verify().ok and client.cache.usage().temporary_files == 0
    assert not client.cache.path(
        EntryKind.PARQUET, published.selected(UNSELECTED)[0].sha256
    ).exists()


# Step 3 --------------------------------------------------------------------------------------


def test_step_3_again_every_read_is_a_cache_hit_and_no_store_is_constructed(
    tmp_path: Path, published: PublishedPartitions, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _canonical_run(_client(tmp_path, published.archive), published)
    recorded = record_archive(monkeypatch)
    client = _client(tmp_path, published.archive)
    again = _read(client, published)
    assert [(record.transport, record.from_cache) for record in again.records] == [
        ("cache", True)
    ] * len(SELECTED)
    assert {record.least_privilege for record in again.records} == {None}
    assert again.value.equals(first.value)
    assert recorded.stores == [] and recorded.reads == [] and recorded.listings == []
    assert client.cache.stats.misses == 0 and client.cache.stats.bytes_fetched == 0


# Step 4 --------------------------------------------------------------------------------------


def test_step_4_offline_with_every_socket_blocked_reads_the_cache_and_2021_is_not_in_cache(
    tmp_path: Path,
    published: PublishedPartitions,
    monkeypatch: pytest.MonkeyPatch,
    _offline: NetworkGuard,
) -> None:
    first = _canonical_run(_client(tmp_path, published.archive), published)
    recorded = record_archive(monkeypatch)
    # The archive is configured, but offline never constructs it.
    client = _client(tmp_path, published.archive, policy="offline")
    (version,) = client.versions(MEASUREMENTS)
    assert version.partition_set == published.partition_set
    offline = _read(client, published)
    assert offline.value.equals(first.value)
    assert {(record.policy, record.from_cache) for record in offline.records} == {
        (Policy.OFFLINE, True)
    }
    with pytest.raises(NotInCache, match="offline policy reads nothing else") as raised:
        _read(client, published, (UNSELECTED,))
    assert published.selected(UNSELECTED)[0].sha256 in str(raised.value)
    assert recorded.stores == [] and recorded.reads == [] and recorded.listings == []
    assert _offline.blocked == []


# Step 5 --------------------------------------------------------------------------------------


def test_step_5_a_shard_changed_in_the_archive_fails_and_is_neither_cached_nor_returned(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    copy = tmp_path / "archive"
    shutil.copytree(published.archive, copy)
    tampered = published.selected(*SELECTED)[0]
    path = copy / f"parquet/v1/{tampered.sha256}.parquet"
    payload = bytearray(path.read_bytes())
    payload[-20] ^= 0xFF
    path.write_bytes(bytes(payload))
    client = _client(tmp_path, copy)
    with pytest.raises(VerificationFailed, match="nothing was stored") as raised:
        _read(client, published)
    # One read of the catalogue and one of the shard; nothing retried, nothing else tried.
    assert recorded.reads == [published.catalogue_key, published.shard_keys(2020)[0]]
    assert raised.value.locations == (
        f"cache {tmp_path.resolve() / 'cache' / 'curated'}",
        f"archive {copy}",
    )
    # No shard is cached: the one entry is the catalogue, which was verified.
    assert not client.cache.path(EntryKind.PARQUET, tampered.sha256).exists()
    usage = client.cache.usage()
    assert usage.entries == 1 and usage.temporary_files == 0 and client.cache.verify().ok
    assert client.cache.path(EntryKind.CATALOGUE_V3, published.catalog_sha256).is_file()


# Step 6 --------------------------------------------------------------------------------------


def test_step_6_a_wrong_version_partition_set_or_value_fails_before_any_shard_is_fetched(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    version, partition_set = published.catalog_sha256, published.partition_set
    for wrong in (version[:16], version.upper(), "latest", f"{version}\n"):
        with pytest.raises(ResolutionError, match="the catalogue's full lowercase SHA-256"):
            client.tables.partitions(MEASUREMENTS, version=wrong, partition_set=partition_set)
    assert recorded.stores == [] and recorded.reads == []
    # Another SHA-256, here the partition set's, names no catalogue: one catalogue read.
    with pytest.raises(ResolutionError, match="no other location is tried"):
        client.tables.partitions(MEASUREMENTS, version=partition_set, partition_set=partition_set)
    assert recorded.reads == [f"catalog/v3/{partition_set}.json"]
    # An unknown partition set and an unknown value: the catalogue is read, no shard.
    with pytest.raises(ResolutionError, match="the pin disagrees with its catalogue"):
        client.tables.partitions(MEASUREMENTS, version=version, partition_set="f" * 64)
    with pytest.raises(ResolutionError, match="no partition year = 2019; nothing was fetched"):
        _read(client, published, (2020, 2019))
    assert recorded.reads[1:] == [published.catalogue_key]
    # With the catalogue cached, neither builds a store.
    stores = len(recorded.stores)
    with pytest.raises(ResolutionError, match="the pin disagrees with its catalogue"):
        client.tables.partitions(MEASUREMENTS, version=version, partition_set=version)
    with pytest.raises(ResolutionError, match="no partition year = 2023"):
        _read(client, published, (2023,))
    assert len(recorded.stores) == stores and recorded.reads[2:] == []
    assert client.cache.usage().entries == 1


# The R2 archive ---------------------------------------------------------------------------------


@pytest.fixture
def r2(monkeypatch: pytest.MonkeyPatch, published: PublishedPartitions) -> R2Built:
    return record_r2(monkeypatch, published.archive)


def _r2_client(root: Path, **options: Any) -> DataClient:
    return DataClient(
        cache=_config(root), archive=ArchiveLocation.r2(settings=READ_SETTINGS), **options
    )


def test_scenario_e_over_r2_with_one_bounded_get_per_selected_shard_then_offline(
    tmp_path: Path, published: PublishedPartitions, r2: R2Built
) -> None:
    client = _r2_client(tmp_path)
    result = _read(client, published)
    keys = [published.catalogue_key, *published.shard_keys(*SELECTED)]
    assert len(r2.adapters) == 1 and r2.lists == []
    assert r2.gets == [f"research/curated/{key}" for key in keys]
    for body, key in zip(r2.bodies, keys, strict=True):
        # Each GET returned its object and no more, in bounded reads, and was closed.
        assert body.returned == (published.archive / key).stat().st_size
        assert all(0 < size <= 1024 * 1024 for size in body.requested) and body.closed
    assert {(record.provider_id, record.least_privilege) for record in result.records} == {
        ("cloudflare-r2", True)
    }
    assert result.value.equals(_expected(published))
    offline = _r2_client(tmp_path, policy="offline")
    gets = list(r2.gets)
    assert _read(offline, published).value.equals(result.value)
    with pytest.raises(NotInCache):
        _read(offline, published, (UNSELECTED,))
    assert r2.gets == gets and len(r2.adapters) == 1


# The results, frozen ----------------------------------------------------------------------------


def _symbolic(records: list[dict[str, Any]], published: PublishedPartitions) -> object:
    """Replace the DuckDB-dependent identities and sizes with names, so the file is stable.

    Each record's size is named after its shard, not looked up by value: two shards may have
    the same size.
    """
    shards = {shard.sha256: shard for shard in published.shards}
    named: list[dict[str, Any]] = []
    for item in records:
        metadata = []
        for record in item["metadata"]:
            shard = shards[record["artifact_sha256"]]
            assert record["size_bytes"] == shard.size_bytes
            assert record["catalog_sha256"] == published.catalog_sha256
            metadata.append(
                {
                    **record,
                    "catalog_sha256": "<catalogue>",
                    "artifact_sha256": f"<{shard.value} shard>",
                    "size_bytes": f"<{shard.value} shard size>",
                }
            )
        named.append({**item, "metadata": metadata})
    return named


def golden_records(
    root: Path, published: PublishedPartitions, monkeypatch: pytest.MonkeyPatch
) -> str:
    """The metadata of steps 2 to 4 and of the R2 archive, as the golden file holds it."""
    steps: list[tuple[str, Retrieved[Any]]] = []
    local = _client(root / "local", published.archive)
    steps.append(("step 2: 2020 and 2022, canonical, empty cache", _read(local, published)))
    steps.append(("step 3: 2020 and 2022, canonical, cached", _read(local, published)))
    offline = _client(root / "local", published.archive, policy="offline")
    steps.append(("step 4: 2020 and 2022, offline", _read(offline, published)))
    record_r2(monkeypatch, published.archive)
    remote = _r2_client(root / "r2")
    steps.append(
        ("r2, read-only pair: 2020 and 2022, canonical, empty cache", _read(remote, published))
    )
    records = [{"step": step, **result.describe()} for step, result in steps]
    return json.dumps(_symbolic(records, published), indent=2) + "\n"


def test_the_metadata_of_each_step_matches_the_golden_file(
    tmp_path: Path, published: PublishedPartitions, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = golden_records(tmp_path, published, monkeypatch)
    assert GOLDEN.read_bytes() == expected.encode("utf-8")
