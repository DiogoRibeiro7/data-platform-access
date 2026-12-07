"""Partitioned tables: selected partitions of one pinned table, verified, as one Arrow table.

The archive is a synthetic partitioned (catalogue v3) archive the lakehouse's own code builds
(``tests/support/curated_archive.py``'s ``build_partitioned``): one example table of six rows,
partitioned by year (2020, 2021 and 2022), cut one row per shard so that each year has two
parts. Every test runs inside the network guard with nothing allowed. One section per rule: the
policies and the one location (no silent upstream fallback), versions and partition sets (no
silent substitution), arguments checked before anything is read, no switch after a failure,
every read verified, a corrupt cache entry failing closed, atomic writes, limits before any
fetch, least privilege and sanitised errors over R2; then outputs and order, metadata and
discovery.
"""

from __future__ import annotations

import shutil
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from data_platform_lakehouse.archive.catalogue import ResearchDataError, sha256
from data_platform_lakehouse.archive.partitioned import PartitionCatalog
from dataexcept import DependencyError
from support.curated_archive import (
    COUNTS,
    MEASUREMENT_ROWS,
    MEASUREMENTS,
    OBSERVATIONS,
    PUBLISHER_SETTINGS,
    READ_SETTINGS,
    PublishedPartitions,
    R2Built,
    Recorded,
    ServiceError,
    build_archive,
    build_partitioned,
    record_archive,
    record_r2,
)
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.cache import Cache, CacheConfig, CachedEntry, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import (
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.outputs import SelectionError
from data_platform_access.policy import Policy
from data_platform_access.result import Retrieved

SECRET = READ_SETTINGS["DPL_CURATED_READ_SECRET_ACCESS_KEY"]
SELECTED = (2020, 2022)
"""The values most tests select: the first and the last, leaving 2021 unread."""


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> PublishedPartitions:
    root = tmp_path_factory.mktemp("partitioned")
    built = build_partitioned(root / "work", root / "archive", rows_per_shard=1)
    assert [(shard.value, shard.part) for shard in built.shards] == [
        (value, part) for value in (2020, 2021, 2022) for part in (0, 1)
    ]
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


def _config(root: Path, **limits: Any) -> CacheConfig:
    return CacheConfig(
        raw_dir=root / "cache" / "raw", curated_dir=root / "cache" / "curated", **limits
    )


def _client(
    root: Path, archive: Path | None, *, policy: str = "canonical", **limits: Any
) -> DataClient:
    location = None if archive is None else ArchiveLocation.local(archive)
    return DataClient(cache=_config(root, **limits), archive=location, policy=policy)


def _read(
    client: DataClient,
    published: PublishedPartitions,
    values: Any = SELECTED,
    **options: Any,
) -> Retrieved[Any]:
    return client.tables.partitions(
        MEASUREMENTS,
        version=published.catalog_sha256,
        partition_set=published.partition_set,
        values=values,
        **options,
    )


def _rows(*values: int) -> list[dict[str, object]]:
    return [row for row in MEASUREMENT_ROWS if not values or row["year"] in values]


def _expected(published: PublishedPartitions, *values: int) -> Any:
    """The selected shards, read from the archive directly, in the catalogue's order."""
    return pa.concat_tables(
        [pq.read_table(published.shard_path(shard)) for shard in published.selected(*values)]
    )


def _files(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _copy(published: PublishedPartitions, root: Path) -> Path:
    copy = root / "archive"
    shutil.copytree(published.archive, copy)
    return copy


def _tamper(path: Path) -> None:
    payload = bytearray(path.read_bytes())
    payload[len(payload) // 2] ^= 1
    path.write_bytes(bytes(payload))


# The policies, and one location only ---------------------------------------------------------


def test_offline_constructs_no_store_and_a_miss_is_not_in_cache(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive, policy="offline")
    curated = f"cache {tmp_path.resolve() / 'cache' / 'curated'}"
    with pytest.raises(NotInCache, match="offline policy reads nothing else") as raised:
        _read(client, published)
    assert raised.value.locations == (curated,) and raised.value.policy == "offline"
    assert _files(tmp_path / "cache") == {}
    # With the catalogue cached (by a canonical discovery), the shards are the miss.
    client.list(policy="canonical")
    reads, stores = list(recorded.reads), len(recorded.stores)
    with pytest.raises(NotInCache, match="parquet entry"):
        _read(client, published)
    assert recorded.reads == reads == [published.catalogue_key]
    assert len(recorded.stores) == stores == 1


def test_canonical_without_an_archive_is_not_in_cache_on_a_miss(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, None)
    with pytest.raises(NotInCache, match="no location was given"):
        _read(client, published)
    assert recorded.stores == [] and recorded.reads == []


def test_canonical_opens_the_archive_only_on_a_miss_and_once_per_call(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    first = _read(client, published)
    assert len(recorded.stores) == 1
    assert recorded.reads == [published.catalogue_key, *published.shard_keys(*SELECTED)]
    assert [record.transport for record in first.records] == ["archive"] * 4
    # 2020 is cached: only 2021's two shards are read, through one more store.
    second = _read(client, published, (2020, 2021))
    assert len(recorded.stores) == 2
    assert recorded.reads[5:] == published.shard_keys(2021)
    assert [record.from_cache for record in second.records] == [True, True, False, False]
    # Everything is cached: nothing is constructed or read.
    third = _read(client, published, ())
    assert len(recorded.stores) == 2 and len(recorded.reads) == 7
    assert all(record.transport == "cache" for record in third.records)
    assert third.value.to_pylist() == _rows()


@pytest.mark.parametrize("policy", ["local", "preferred", "remote", "hybrid"])
def test_other_policies_are_refused_even_when_cached(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded, policy: str
) -> None:
    client = _client(tmp_path, published.archive)
    _read(client, published)
    reads = list(recorded.reads)
    with pytest.raises(PolicyNotSupported, match="refused rather than replaced"):
        _read(client, published, policy=policy)
    assert recorded.reads == reads


@pytest.mark.parametrize("policy", ["Offline", "OFFLINE", " canonical", "latest", ""])
def test_unknown_policy_names_are_refused_not_guessed(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded, policy: str
) -> None:
    client = _client(tmp_path, published.archive)
    with pytest.raises(PolicyRefused, match="Unknown retrieval policy"):
        _read(client, published, policy=policy)
    assert recorded.stores == []


def test_the_client_s_policy_is_the_default_and_a_call_may_name_another(
    tmp_path: Path, published: PublishedPartitions
) -> None:
    client = _client(tmp_path, published.archive, policy="offline")
    with pytest.raises(NotInCache):
        _read(client, published)
    fetched = _read(client, published, policy=Policy.CANONICAL)
    assert {record.policy for record in fetched.records} == {Policy.CANONICAL}
    hit = _read(client, published)
    assert {(record.policy, record.from_cache) for record in hit.records} == {
        (Policy.OFFLINE, True)
    }


# Versions and partition sets: full SHA-256 values, never substituted ----------------------------


@pytest.mark.parametrize(
    "version", ["latest", "0" * 63, "0" * 65, "0" * 64 + "\n", "A" * 64, None, 7]
)
def test_a_version_is_a_full_sha256_checked_before_anything_is_read(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded, version: object
) -> None:
    client = _client(tmp_path, published.archive)
    with pytest.raises(ResolutionError, match="the catalogue's full lowercase SHA-256"):
        client.tables.partitions(
            MEASUREMENTS,
            version=version,  # type: ignore[arg-type]
            partition_set=published.partition_set,
        )
    assert recorded.stores == [] and recorded.reads == []


@pytest.mark.parametrize("partition_set", ["latest", "f" * 12, "F" * 64, "", None, 7])
def test_a_partition_set_is_a_full_sha256_checked_before_anything_is_read(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded, partition_set: object
) -> None:
    client = _client(tmp_path, published.archive)
    with pytest.raises(ResolutionError, match="A partition set is its full lowercase SHA-256"):
        client.tables.partitions(
            MEASUREMENTS,
            version=published.catalog_sha256,
            partition_set=partition_set,  # type: ignore[arg-type]
        )
    assert recorded.stores == [] and recorded.reads == []


@pytest.mark.parametrize("dataset", ["Example.measurements", "measurements", "", None])
def test_a_dataset_is_named_by_its_full_id(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded, dataset: object
) -> None:
    client = _client(tmp_path, published.archive)
    with pytest.raises(ResolutionError, match="A dataset is named by its ID"):
        client.tables.partitions(
            dataset,  # type: ignore[arg-type]
            version=published.catalog_sha256,
            partition_set=published.partition_set,
        )
    assert recorded.stores == []


def test_another_sha256_is_one_catalogue_read_and_nothing_is_substituted(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    # The partition set's own SHA-256 names no catalogue.
    other = published.partition_set
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        client.tables.partitions(MEASUREMENTS, version=other, partition_set=other)
    assert isinstance(raised.value.__cause__, FileNotFoundError)
    assert recorded.reads == [f"catalog/v3/{other}.json"]
    assert _files(tmp_path / "cache") == {}


def test_a_catalogue_the_lakehouse_cannot_read_as_partitioned_fails(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    copy = _copy(published, tmp_path)
    payload = b'{"schema_version":2}\n'
    identity = sha256(payload)
    (copy / f"catalog/v3/{identity}.json").write_bytes(payload)
    client = _client(tmp_path, copy)
    with pytest.raises(ResolutionError, match="not a partitioned catalogue the lakehouse reads"):
        client.tables.partitions(
            MEASUREMENTS, version=identity, partition_set=published.partition_set
        )
    assert recorded.reads == [f"catalog/v3/{identity}.json"]


def test_an_unknown_partition_set_fails_before_any_shard_is_fetched(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    other = published.shards[0].sha256
    for _ in range(2):
        with pytest.raises(ResolutionError, match="the pin disagrees with its catalogue") as raised:
            client.tables.partitions(
                MEASUREMENTS, version=published.catalog_sha256, partition_set=other
            )
        assert published.partition_set in str(raised.value) and other in str(raised.value)
    # The catalogue was read once, then from the cache: no shard, and no other set.
    assert recorded.reads == [published.catalogue_key] and len(recorded.stores) == 1
    assert not any(name.startswith("parquet/") for name in _files(tmp_path / "cache/curated"))


def test_an_unknown_partition_value_fails_before_any_shard_is_fetched(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    for _ in range(2):
        with pytest.raises(ResolutionError, match="no partition year = 1999; nothing was fetched"):
            _read(client, published, (2020, 1999))
    assert recorded.reads == [published.catalogue_key] and len(recorded.stores) == 1


def test_a_catalogue_without_the_table_fails(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    with pytest.raises(ResolutionError, match=r"holds no table example\.missing"):
        client.tables.partitions(
            "example.missing",
            version=published.catalog_sha256,
            partition_set=published.partition_set,
        )
    assert recorded.reads == [published.catalogue_key]


def test_load_and_describe_refuse_a_partitioned_version(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    (version,) = client.versions(MEASUREMENTS)
    reads = list(recorded.reads)
    for call in (client.load, client.stream, client.describe):
        with pytest.raises(ResolutionError, match=r"read with tables\.partitions"):
            call(MEASUREMENTS, version=version.version)
    assert recorded.reads == reads


# Arguments, checked before anything is read --------------------------------------------------


@pytest.mark.parametrize(
    ("values", "error"),
    [
        ("2020", TypeError),
        (b"2020", TypeError),
        ({2020}, TypeError),
        (2020, TypeError),
        ((2020, True), TypeError),
        ((2020.0,), TypeError),
        (("2020",), TypeError),
        ((2020, 2020), ValueError),
    ],
)
def test_values_are_distinct_integers_checked_before_anything_is_read(
    tmp_path: Path,
    published: PublishedPartitions,
    recorded: Recorded,
    values: object,
    error: type[Exception],
) -> None:
    client = _client(tmp_path, published.archive)
    with pytest.raises(error, match="partition value"):
        _read(client, published, values)
    assert recorded.stores == [] and recorded.reads == []


def test_the_path_output_is_a_selection_error_before_anything_is_read(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    client = _client(tmp_path, published.archive)
    with pytest.raises(SelectionError, match="several shards"):
        _read(client, published, output="path")
    with pytest.raises(ValueError, match="output is one of"):
        _read(client, published, output="parquet")
    assert recorded.stores == [] and recorded.reads == []


@pytest.mark.parametrize("library", ["pandas", "polars"])
def test_a_missing_extra_is_reported_before_anything_is_read(
    tmp_path: Path,
    published: PublishedPartitions,
    recorded: Recorded,
    monkeypatch: pytest.MonkeyPatch,
    library: str,
) -> None:
    monkeypatch.setitem(sys.modules, library, None)
    client = _client(tmp_path, published.archive)
    with pytest.raises(DependencyError, match=rf"data-platform-access\[{library}\]"):
        _read(client, published, output=library)
    assert recorded.stores == [] and recorded.reads == []


# No switch of location after a failure --------------------------------------------------------


def test_a_missing_shard_fails_after_its_one_read_and_nothing_else_is_read(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    copy = _copy(published, tmp_path)
    missing = published.selected(2022)[0]
    (copy / f"parquet/v1/{missing.sha256}.parquet").unlink()
    client = _client(tmp_path, copy)
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        _read(client, published)
    assert raised.value.locations[-1] == f"archive {copy}"
    assert isinstance(raised.value.__cause__, FileNotFoundError)
    # The catalogue, 2020's shards and the missing one; not the shard after it.
    keys = published.shard_keys(*SELECTED)
    assert recorded.reads == [published.catalogue_key, *keys[:3]]
    assert len(recorded.stores) == 1


# Every read verified --------------------------------------------------------------------------


@pytest.mark.parametrize("position", [0, 3], ids=["first shard", "last shard"])
def test_archive_shards_that_differ_from_their_pin_are_never_cached_or_returned(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded, position: int
) -> None:
    copy = _copy(published, tmp_path)
    tampered = published.selected(*SELECTED)[position]
    _tamper(copy / f"parquet/v1/{tampered.sha256}.parquet")
    client = _client(tmp_path, copy)
    with pytest.raises(VerificationFailed, match="nothing was stored") as raised:
        _read(client, published)
    assert raised.value.locations == (
        f"cache {tmp_path.resolve() / 'cache' / 'curated'}",
        f"archive {copy}",
    )
    keys = published.shard_keys(*SELECTED)
    assert recorded.reads == [published.catalogue_key, *keys[: position + 1]]
    assert not client.cache.path(EntryKind.PARQUET, tampered.sha256).exists()
    # What is cached is verified: the catalogue, and any shard before the tampered one.
    cached = _files(tmp_path / "cache" / "curated")
    assert len(cached) == 1 + position
    assert client.cache.verify().ok and client.cache.usage().temporary_files == 0


def test_an_archive_catalogue_that_differs_from_its_identity_is_never_cached(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    copy = _copy(published, tmp_path)
    _tamper(copy / published.catalogue_key)
    client = _client(tmp_path, copy)
    with pytest.raises(VerificationFailed, match="nothing was stored"):
        _read(client, published)
    assert recorded.reads == [published.catalogue_key]
    assert _files(tmp_path / "cache") == {}


def test_shards_changed_after_their_verification_are_never_returned(
    tmp_path: Path, published: PublishedPartitions, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _client(tmp_path, published.archive)
    _read(client, published)
    path = client.cache.path(EntryKind.PARQUET, published.selected(2022)[1].sha256)
    original = path.read_bytes()
    resolve = Cache.resolve

    def resolve_then_change(self: Cache, kind: Any, *args: Any, **kwargs: Any) -> CachedEntry:
        found = resolve(self, kind, *args, **kwargs)
        if found.path == path:
            _tamper(path)
        return found

    # Changed after the cache verified it: the lakehouse's own offline check refuses it.
    with monkeypatch.context() as patch:
        patch.setattr(Cache, "resolve", resolve_then_change)
        with pytest.raises(ResolutionError, match="the cache changed") as raised:
            _read(client, published)
    assert isinstance(raised.value.__cause__, ResearchDataError)
    path.write_bytes(original)
    load = PartitionCatalog.load

    def load_then_change(self: PartitionCatalog, *args: Any, **kwargs: Any) -> dict[str, object]:
        report = load(self, *args, **kwargs)
        _tamper(path)
        return report

    # Changed after the lakehouse's check: the bytes read for the result are hashed again.
    with monkeypatch.context() as patch:
        patch.setattr(PartitionCatalog, "load", load_then_change)
        with pytest.raises(VerificationFailed, match="changed after it was verified"):
            _read(client, published)
    assert path.read_bytes() != original


# A corrupt cache entry fails closed -----------------------------------------------------------


@pytest.mark.parametrize("which", ["catalogue", "shard"])
def test_a_corrupt_cache_entry_fails_closed_and_only_invalidate_removes_it(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded, which: str
) -> None:
    client = _client(tmp_path, published.archive)
    expected = _read(client, published).value
    shard = published.selected(2020)[1]
    sha256 = published.catalog_sha256 if which == "catalogue" else shard.sha256
    kind = EntryKind.CATALOGUE_V3 if which == "catalogue" else EntryKind.PARQUET
    path = client.cache.path(kind, sha256)
    _tamper(path)
    corrupt = path.read_bytes()
    stores, reads = len(recorded.stores), list(recorded.reads)
    for policy in ("canonical", "offline"):
        with pytest.raises(VerificationFailed, match="left in place, not fetched again"):
            _read(client, published, policy=policy)
    if which == "catalogue":
        with pytest.raises(VerificationFailed):
            client.list(policy="offline")
    # Not fetched again, deleted or replaced.
    assert path.read_bytes() == corrupt
    assert len(recorded.stores) == stores and recorded.reads == reads
    assert [check.sha256 for check in client.cache.verify().failures] == [sha256]
    assert client.cache.invalidate(sha256) is True
    again = _read(client, published)
    assert again.value.equals(expected)
    assert recorded.reads[len(reads) :] == [kind.key(sha256)]


# Atomic writes ----------------------------------------------------------------------------------


def test_fetched_shards_are_linked_into_place_with_no_temporary_file_left(
    tmp_path: Path, published: PublishedPartitions
) -> None:
    client = _client(tmp_path, published.archive)
    _read(client, published)
    usage = client.cache.usage()
    assert usage.entries == 5 and usage.temporary_files == 0 and usage.other_files == 0
    assert client.cache.verify().ok
    cached = _files(tmp_path / "cache" / "curated")
    assert sorted(cached) == sorted([published.catalogue_key, *published.shard_keys(*SELECTED)])
    for name, payload in cached.items():
        assert payload == (published.archive / name).read_bytes()


# Limits before any fetch -------------------------------------------------------------------------


def test_a_shard_over_the_cache_s_limit_is_refused_before_any_shard_is_fetched(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    largest = max(shard.size_bytes for shard in published.selected(*SELECTED))
    client = _client(tmp_path, published.archive, max_artifact_bytes=largest - 1)
    with pytest.raises(PolicyRefused, match="limit for parquet entries; no shard was fetched"):
        _read(client, published)
    assert recorded.reads == [published.catalogue_key]


def test_the_selection_over_the_cache_s_budget_is_refused_before_any_shard_is_fetched(
    tmp_path: Path, published: PublishedPartitions, recorded: Recorded
) -> None:
    catalogue = (published.archive / published.catalogue_key).stat().st_size
    needed = sum(shard.size_bytes for shard in published.selected(*SELECTED))
    # Room for every shard but the last byte: the first shards would fit, but none is fetched.
    client = _client(tmp_path, published.archive, max_total_bytes=catalogue + needed - 1)
    with pytest.raises(PolicyRefused, match="budget; no shard was fetched") as raised:
        _read(client, published)
    assert f"needs {needed} bytes for 4 shards" in str(raised.value)
    assert recorded.reads == [published.catalogue_key]
    # Cached shards are not counted again: with 2020 cached, 2022 alone fits.
    roomy = _client(tmp_path / "roomy", published.archive)
    _read(roomy, published, (2020,))
    budget = roomy.cache.usage().size_bytes + sum(
        shard.size_bytes for shard in published.selected(2022)
    )
    bounded = _client(tmp_path / "roomy", published.archive, max_total_bytes=budget)
    assert _read(bounded, published).value.to_pylist() == _rows(*SELECTED)


# Least privilege, sanitised errors and the R2 archive --------------------------------------------


@pytest.fixture
def r2(monkeypatch: pytest.MonkeyPatch, published: PublishedPartitions) -> R2Built:
    return record_r2(monkeypatch, published.archive)


def _r2_client(root: Path, settings: dict[str, str], **options: Any) -> DataClient:
    return DataClient(cache=_config(root), archive=ArchiveLocation.r2(settings=settings), **options)


def test_the_r2_archive_is_read_with_one_bounded_get_per_selected_shard(
    tmp_path: Path, published: PublishedPartitions, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, READ_SETTINGS)
    result = _read(client, published)
    keys = [published.catalogue_key, *published.shard_keys(*SELECTED)]
    assert len(r2.adapters) == 1 and r2.lists == []
    assert r2.gets == [f"research/curated/{key}" for key in keys]
    for body, key in zip(r2.bodies, keys, strict=True):
        assert body.returned == (published.archive / key).stat().st_size
        assert all(0 < size <= 1024 * 1024 for size in body.requested) and body.closed
    assert {(record.provider_id, record.least_privilege) for record in result.records} == {
        ("cloudflare-r2", True)
    }
    assert result.value.equals(_expected(published, *SELECTED))
    # Cached now: no adapter, no request.
    again = _read(client, published)
    assert len(r2.adapters) == 1 and len(r2.gets) == 5
    assert {record.least_privilege for record in again.records} == {None}


def test_requiring_least_privilege_refuses_the_publisher_pair_before_any_request(
    tmp_path: Path, published: PublishedPartitions, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, PUBLISHER_SETTINGS, require_least_privilege=True)
    with pytest.raises(PolicyRefused, match="least privilege is required"):
        _read(client, published)
    assert r2.adapters == [] and r2.gets == []
    broader = _r2_client(tmp_path, PUBLISHER_SETTINGS)
    assert {record.least_privilege for record in _read(broader, published).records} == {False}


def test_an_r2_failure_on_a_shard_is_one_get_and_its_error_shows_no_credential(
    tmp_path: Path, published: PublishedPartitions, r2: R2Built
) -> None:
    failing = published.shard_keys(2022)[0]
    r2.errors[failing] = ServiceError(
        "SlowDown",
        f"GET https://example-bucket.example.org/{failing}?X-Amz-Signature=abc123"
        f"&X-Amz-Credential=1111 failed for secret {SECRET} with token=example-token",
    )
    client = _r2_client(tmp_path, READ_SETTINGS)
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        _read(client, published)
    message = str(raised.value)
    for leaked in ("X-Amz", "abc123", SECRET, "example-token", "example.org", "example-bucket"):
        assert leaked not in message
    assert raised.value.locations[-1] == "archive (curated-read role)"
    keys = [published.catalogue_key, *published.shard_keys(*SELECTED)[:3]]
    assert r2.gets == [f"research/curated/{key}" for key in keys]
    assert len(r2.adapters) == 1


# Outputs and order -----------------------------------------------------------------------------


def test_the_selection_is_one_table_in_the_catalogue_s_order_whatever_the_order_asked(
    tmp_path: Path, published: PublishedPartitions
) -> None:
    client = _client(tmp_path, published.archive)
    forward = _read(client, published, (2020, 2022))
    backward = _read(client, published, (2022, 2020))
    assert forward.value.equals(backward.value)
    assert forward.value.equals(_expected(published, *SELECTED))
    assert forward.value.to_pylist() == _rows(*SELECTED)
    order = [shard.sha256 for shard in published.selected(*SELECTED)]
    assert [record.artifact_sha256 for record in backward.records] == order
    everything = _read(client, published, ())
    assert everything.value.to_pylist() == _rows() and len(everything.records) == 6
    single = _read(client, published, [2021])
    assert single.value.to_pylist() == _rows(2021) and isinstance(single.metadata, tuple)


def test_every_output_is_a_conversion_of_the_same_table(
    tmp_path: Path, published: PublishedPartitions
) -> None:
    client = _client(tmp_path, published.archive)
    table = _read(client, published).value
    batches = _read(client, published, output="batches").value
    assert pa.Table.from_batches(batches).equals(table)
    assert _read(client, published, output="records").value == _rows(*SELECTED)
    frame = _read(client, published, output="pandas").value
    assert frame["year"].tolist() == [2020, 2020, 2022, 2022]
    polars_frame = _read(client, published, output="polars").value
    assert polars_frame["region"].to_list() == ["north", "south", "north", "south"]


# Metadata --------------------------------------------------------------------------------------


def test_each_shard_read_has_its_own_metadata_record(
    tmp_path: Path, published: PublishedPartitions
) -> None:
    client = _client(tmp_path, published.archive)
    fetched = _read(client, published)
    hit = _read(client, published)
    for result, transport in ((fetched, "archive"), (hit, "cache")):
        assert isinstance(result.metadata, tuple)
        records = [record.describe() for record in result.records]
        assert records == [
            {
                "schema_version": 1,
                "dataset_id": MEASUREMENTS,
                "catalog_sha256": published.catalog_sha256,
                "artifact_sha256": shard.sha256,
                "size_bytes": shard.size_bytes,
                "policy": "canonical",
                "provider_id": "local",
                "role": "canonical",
                "transport": transport,
                "from_cache": transport == "cache",
                "verified": True,
                "least_privilege": None,
            }
            for shard in published.selected(*SELECTED)
        ]


# Discovery -------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def mixed(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, PublishedPartitions]:
    """One archive with a generic v2 catalogue and a partitioned v3 one."""
    root = tmp_path_factory.mktemp("mixed")
    build_archive(root / "work-v2", root / "archive")
    return root / "archive", build_partitioned(root / "work-v3", root / "archive")


def test_discovery_lists_partitioned_versions_after_the_whole_tables(
    tmp_path: Path, mixed: tuple[Path, PublishedPartitions], recorded: Recorded
) -> None:
    archive, published = mixed
    client = _client(tmp_path, archive)
    found = client.list()
    assert [item.dataset_id for item in found] == [COUNTS, OBSERVATIONS, MEASUREMENTS]
    assert recorded.listings == ["catalog/v1/", "catalog/v2/", "catalog/v3/"]
    assert recorded.reads[-1] == published.catalogue_key and len(recorded.stores) == 1
    whole, partitioned = found[0], found[-1]
    assert whole.partition_set is None and whole.partitioned is None
    assert (whole.partition_column, whole.partition_values) == (None, ())
    assert partitioned.version == published.catalog_sha256
    assert partitioned.partition_set == partitioned.artifact_sha256 == published.partition_set
    assert partitioned.partition_column == "year"
    assert partitioned.partition_values == (2020, 2021, 2022)
    assert partitioned.size_bytes == sum(shard.size_bytes for shard in published.shards)
    assert partitioned.rows == 6 and partitioned.columns == ("region", "year", "value")
    assert partitioned.describe() == published.table
    assert partitioned.describe()["state"] == "archived_partitioned_parquet"
    # Search and the filters see both kinds; versions shows the partitioned one alone.
    assert [item.dataset_id for item in client.search("measurements")] == [MEASUREMENTS]
    assert [item.dataset_id for item in client.list(column="region")] == [COUNTS, MEASUREMENTS]
    (version,) = client.versions(MEASUREMENTS)
    assert version.partition_set is not None
    result = client.tables.partitions(
        MEASUREMENTS, version=version.version, partition_set=version.partition_set, values=[2021]
    )
    assert result.value.to_pylist() == _rows(2021)
    # Offline, from the cache alone.
    reads = list(recorded.reads)
    assert client.list(policy="offline") == found
    assert recorded.reads == reads
