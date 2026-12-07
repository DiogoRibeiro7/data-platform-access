"""The data client: discovery and verified retrieval of pinned curated tables.

The archive is a synthetic generic Silver archive the lakehouse's own code builds
(``tests/support/curated_archive.py``): two catalogue versions of two tables. Every test runs
inside the network guard with nothing allowed. One section per rule: the policies and the one
location (no silent upstream fallback), versions (no silent substitution), no switch after a
failure, every read verified, a corrupt cache entry failing closed, atomic writes, limits before
any fetch, least privilege, sanitised errors; then the R2 path, configuration from the
environment, outputs, discovery and the raw facade.
"""

from __future__ import annotations

import io
import shutil
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from data_platform_core.config.errors import ConfigurationError
from dataexcept import DependencyError
from support.curated_archive import (
    COUNTS,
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

from data_platform_access import client as client_module
from data_platform_access.cache import Cache, CacheConfig, CachedEntry, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient, DatasetVersion, Tables
from data_platform_access.errors import (
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.outputs import SelectionError
from data_platform_access.policy import Policy
from data_platform_access.raw import RawFiles, RawTransportFactory

SECRET = READ_SETTINGS["DPL_CURATED_READ_SECRET_ACCESS_KEY"]
PUBLISHER_SECRET = PUBLISHER_SETTINGS["DPL_CURATED_SECRET_ACCESS_KEY"]


@dataclass(frozen=True)
class Archive:
    """Two catalogue versions published into one archive directory."""

    first: Published
    second: Published

    @property
    def root(self) -> Path:
        return self.first.archive


@pytest.fixture(scope="module")
def archive(tmp_path_factory: pytest.TempPathFactory) -> Archive:
    root = tmp_path_factory.mktemp("curated")
    first = build_archive(root / "work-0", root / "archive", variant=0)
    second = build_archive(root / "work-1", root / "archive", variant=1)
    assert first.catalog_sha256 != second.catalog_sha256
    return Archive(first, second)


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


def _files(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _keys(published: Published, dataset: str) -> list[str]:
    return [
        f"catalog/v2/{published.catalog_sha256}.json",
        f"parquet/v1/{published.parquet(dataset)}.parquet",
    ]


# The policies, and one location only ---------------------------------------------------------


def test_offline_constructs_no_store_and_a_miss_is_not_in_cache(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root, policy="offline")
    version = archive.first.catalog_sha256
    calls: list[Callable[[], object]] = [
        lambda: client.load(OBSERVATIONS, version=version),
        lambda: client.stream(OBSERVATIONS, version=version),
        lambda: client.describe(OBSERVATIONS, version=version),
    ]
    for call in calls:
        with pytest.raises(NotInCache) as raised:
            call()
        assert raised.value.policy == "offline"
        assert raised.value.locations == (f"cache {tmp_path.resolve() / 'cache' / 'curated'}",)
    assert client.list() == () and client.versions(OBSERVATIONS) == ()
    assert recorded.stores == [] and recorded.reads == [] and recorded.listings == []
    assert _files(tmp_path / "cache") == {}


def test_canonical_without_an_archive_is_not_in_cache_on_a_miss(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, None)
    with pytest.raises(NotInCache, match="no location was given"):
        client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    assert client.list() == ()
    assert recorded.stores == [] and recorded.reads == []


def test_canonical_opens_the_archive_only_on_a_miss_and_once_per_call(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root)
    first = client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    assert len(recorded.stores) == 1
    assert recorded.reads == _keys(archive.first, OBSERVATIONS)
    assert first.metadata == first.records[0] and first.records[0].transport == "archive"
    # The catalogue is now cached: the next table of it needs one read, of its Parquet only.
    client.load(COUNTS, version=archive.first.catalog_sha256)
    assert len(recorded.stores) == 2
    assert recorded.reads[2:] == _keys(archive.first, COUNTS)[1:]
    # Everything is cached: nothing is constructed or read.
    again = client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    assert len(recorded.stores) == 2 and len(recorded.reads) == 3
    assert again.records[0].transport == "cache" and again.value.equals(first.value)


@pytest.mark.parametrize("policy", ["local", "preferred", "remote", "hybrid"])
def test_other_policies_are_refused_even_when_cached(
    tmp_path: Path, archive: Archive, recorded: Recorded, policy: str
) -> None:
    client = _client(tmp_path, archive.root)
    version = archive.first.catalog_sha256
    client.load(OBSERVATIONS, version=version)
    reads = list(recorded.reads)
    calls: list[Callable[[], object]] = [
        lambda: client.load(OBSERVATIONS, version=version, policy=policy),
        lambda: client.stream(OBSERVATIONS, version=version, policy=policy),
        lambda: client.describe(OBSERVATIONS, version=version, policy=policy),
        lambda: client.list(policy=policy),
        lambda: client.search("example", policy=policy),
        lambda: client.versions(OBSERVATIONS, policy=policy),
        lambda: client.resolve_contract(tmp_path / "unused.json", policy=policy),
    ]
    for call in calls:
        with pytest.raises(PolicyNotSupported, match="refused rather than replaced"):
            call()
    with pytest.raises(PolicyNotSupported):
        DataClient(cache=_config(tmp_path), policy=policy)
    assert recorded.reads == reads


@pytest.mark.parametrize("policy", ["Offline", "OFFLINE", " canonical", "latest", ""])
def test_unknown_policy_names_are_refused_not_guessed(tmp_path: Path, policy: str) -> None:
    client = _client(tmp_path, None)
    with pytest.raises(PolicyRefused, match="Unknown retrieval policy"):
        client.load(OBSERVATIONS, version="0" * 64, policy=policy)


def test_the_client_s_policy_is_the_default_and_a_call_may_name_another(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root, policy="offline")
    assert client.policy is Policy.OFFLINE and client.raw.policy is Policy.OFFLINE
    version = archive.first.catalog_sha256
    with pytest.raises(NotInCache):
        client.load(OBSERVATIONS, version=version)
    fetched = client.load(OBSERVATIONS, version=version, policy=Policy.CANONICAL)
    assert fetched.records[0].policy is Policy.CANONICAL
    hit = client.load(OBSERVATIONS, version=version)
    assert hit.records[0].policy is Policy.OFFLINE and hit.records[0].from_cache


# Versions: full SHA-256 values, never substituted -------------------------------------------


@pytest.mark.parametrize(
    "version",
    ["latest", "main", "0" * 63, "0" * 65, "0" * 64 + "\n", "A" * 64, " " + "0" * 63, None, 7],
)
def test_a_version_is_a_full_sha256_checked_before_anything_is_read(
    tmp_path: Path, archive: Archive, recorded: Recorded, version: object
) -> None:
    client = _client(tmp_path, archive.root)
    for call in (client.load, client.stream, client.describe):
        with pytest.raises(ResolutionError, match="the catalogue's full lowercase SHA-256"):
            call(OBSERVATIONS, version=version)  # type: ignore[arg-type]
    assert recorded.stores == [] and recorded.reads == []


def test_a_prefix_of_the_version_is_refused(tmp_path: Path, archive: Archive) -> None:
    client = _client(tmp_path, archive.root)
    with pytest.raises(ResolutionError, match="never a name such as 'latest' or an abbreviation"):
        client.load(OBSERVATIONS, version=archive.first.catalog_sha256[:12])


@pytest.mark.parametrize("dataset", ["Example.observations", "observations", "", "a.b.c", None])
def test_a_dataset_is_named_by_its_full_id(
    tmp_path: Path, archive: Archive, recorded: Recorded, dataset: object
) -> None:
    client = _client(tmp_path, archive.root)
    with pytest.raises(ResolutionError, match="A dataset is named by its ID"):
        client.load(dataset, version=archive.first.catalog_sha256)  # type: ignore[arg-type]
    with pytest.raises(ResolutionError, match="A dataset is named by its ID"):
        client.versions(dataset)  # type: ignore[arg-type]
    assert recorded.stores == []


def test_another_sha256_fails_with_one_read_and_nothing_is_substituted(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root)
    other = "f" * 64
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        client.load(OBSERVATIONS, version=other)
    assert isinstance(raised.value.__cause__, FileNotFoundError)
    assert recorded.reads == [f"catalog/v2/{other}.json"]
    assert _files(tmp_path / "cache") == {}


def test_a_catalogue_that_does_not_hold_the_table_fails(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root)
    with pytest.raises(ResolutionError, match=r"holds no table example\.missing"):
        client.load("example.missing", version=archive.first.catalog_sha256)
    # Only the catalogue was read; no table of it, and no other version.
    assert recorded.reads == [f"catalog/v2/{archive.first.catalog_sha256}.json"]


def test_versions_lists_every_version_in_identity_order_and_none_is_latest(
    tmp_path: Path, archive: Archive
) -> None:
    client = _client(tmp_path, archive.root)
    found = client.versions(OBSERVATIONS)
    expected = sorted((archive.first.catalog_sha256, archive.second.catalog_sha256))
    assert [item.version for item in found] == expected
    assert all(item.dataset_id == OBSERVATIONS for item in found)
    by_version = {item.version: item for item in found}
    for published in (archive.first, archive.second):
        item = by_version[published.catalog_sha256]
        assert item.artifact_sha256 == published.parquet(OBSERVATIONS)
        assert item.size_bytes == published.size(OBSERVATIONS)
    # Each version loads its own bytes; neither stands in for the other.
    for item in found:
        result = client.load(OBSERVATIONS, version=item.version)
        assert result.records[0].artifact_sha256 == item.artifact_sha256
    assert client.versions("example.unknown") == ()


# No switch of location after a failure --------------------------------------------------------


def test_a_missing_archive_object_fails_after_its_one_read(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    copy = tmp_path / "archive"
    shutil.copytree(archive.root, copy)
    (copy / f"parquet/v1/{archive.first.parquet(OBSERVATIONS)}.parquet").unlink()
    client = _client(tmp_path, copy)
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    assert raised.value.locations[-1] == f"archive {copy}"
    assert isinstance(raised.value.__cause__, FileNotFoundError)
    assert recorded.reads == _keys(archive.first, OBSERVATIONS) and len(recorded.stores) == 1


def test_a_local_archive_that_does_not_exist_is_never_created(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    missing = tmp_path / "no-archive"
    client = _client(tmp_path, missing)
    with pytest.raises(ResolutionError, match="not an existing directory"):
        client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    assert not missing.exists() and recorded.stores == []


# Every read verified --------------------------------------------------------------------------


def _tamper(path: Path) -> None:
    payload = bytearray(path.read_bytes())
    payload[len(payload) // 2] ^= 1
    path.write_bytes(bytes(payload))


@pytest.mark.parametrize("which", ["catalogue", "table"])
def test_archive_bytes_that_differ_from_their_pin_are_never_cached(
    tmp_path: Path, archive: Archive, recorded: Recorded, which: str
) -> None:
    copy = tmp_path / "archive"
    shutil.copytree(archive.root, copy)
    catalogue, table = _keys(archive.first, OBSERVATIONS)
    _tamper(copy / (catalogue if which == "catalogue" else table))
    client = _client(tmp_path, copy)
    with pytest.raises(VerificationFailed, match="nothing was stored"):
        client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    assert recorded.reads == ([catalogue] if which == "catalogue" else [catalogue, table])
    cached = _files(tmp_path / "cache")
    assert all(not name.startswith("parquet/") for name in cached)
    assert (cached == {}) is (which == "catalogue")
    assert client.cache.verify().ok and client.cache.usage().temporary_files == 0


def test_bytes_changed_after_verification_are_not_returned(
    tmp_path: Path, archive: Archive, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _client(tmp_path, archive.root)
    version = archive.first.catalog_sha256
    path = client.load(OBSERVATIONS, version=version, output="path").value
    original = path.read_bytes()
    resolve = Cache.resolve

    def resolve_then_change(self: Cache, kind: Any, *args: Any, **kwargs: Any) -> CachedEntry:
        found = resolve(self, kind, *args, **kwargs)
        if kind is EntryKind.PARQUET:
            _tamper(found.path)
        return found

    monkeypatch.setattr(Cache, "resolve", resolve_then_change)
    for call in (client.load, client.stream):
        with pytest.raises(VerificationFailed, match="changed after it was verified"):
            call(OBSERVATIONS, version=version)
        assert path.read_bytes() != original
        path.write_bytes(original)


# A corrupt cache entry fails closed -----------------------------------------------------------


@pytest.mark.parametrize("which", ["catalogue", "table"])
def test_a_corrupt_cache_entry_fails_closed_and_only_invalidate_removes_it(
    tmp_path: Path, archive: Archive, recorded: Recorded, which: str
) -> None:
    client = _client(tmp_path, archive.root)
    version = archive.first.catalog_sha256
    expected = client.load(OBSERVATIONS, version=version).value
    sha256 = version if which == "catalogue" else archive.first.parquet(OBSERVATIONS)
    kind = EntryKind.CATALOGUE_V2 if which == "catalogue" else EntryKind.PARQUET
    path = client.cache.path(kind, sha256)
    _tamper(path)
    corrupt = path.read_bytes()
    stores, reads = len(recorded.stores), list(recorded.reads)
    for policy in ("canonical", "offline"):
        with pytest.raises(VerificationFailed, match="left in place, not fetched again"):
            client.load(OBSERVATIONS, version=version, policy=policy)
    if which == "catalogue":
        with pytest.raises(VerificationFailed):
            client.list(policy="offline")
    # Not refetched, deleted or replaced.
    assert path.read_bytes() == corrupt
    assert len(recorded.stores) == stores and recorded.reads == reads
    assert [check.sha256 for check in client.cache.verify().failures] == [sha256]
    assert client.cache.invalidate(sha256) is True
    again = client.load(OBSERVATIONS, version=version)
    assert again.value.equals(expected) and again.records[0].verified
    assert recorded.reads[len(reads) :] == [kind.key(sha256)]


# Atomic writes ----------------------------------------------------------------------------------


def test_fetched_entries_are_linked_into_place_with_no_temporary_file_left(
    tmp_path: Path, archive: Archive
) -> None:
    client = _client(tmp_path, archive.root)
    client.load(COUNTS, version=archive.first.catalog_sha256)
    usage = client.cache.usage()
    assert usage.entries == 2 and usage.temporary_files == 0 and usage.other_files == 0
    assert client.cache.verify().ok
    for name, payload in _files(tmp_path / "cache" / "curated").items():
        assert payload == (archive.root / name).read_bytes()


# Limits before any fetch -------------------------------------------------------------------------


def test_a_table_over_the_cache_s_limit_is_refused_before_it_is_fetched(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    size = archive.first.size(OBSERVATIONS)
    client = _client(tmp_path, archive.root, max_artifact_bytes=size - 1)
    with pytest.raises(PolicyRefused, match="limit for parquet entries; nothing was fetched"):
        client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    # Its size comes from the catalogue, which is all that was read.
    assert recorded.reads == _keys(archive.first, OBSERVATIONS)[:1]
    assert not any(name.startswith("parquet/") for name in _files(tmp_path / "cache" / "curated"))


def test_a_table_over_the_cache_s_budget_is_refused_before_it_is_fetched(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    catalogue = (archive.root / _keys(archive.first, OBSERVATIONS)[0]).stat().st_size
    budget = catalogue + archive.first.size(OBSERVATIONS) - 1
    client = _client(tmp_path, archive.root, max_total_bytes=budget)
    with pytest.raises(PolicyRefused, match="budget; nothing was fetched"):
        client.load(OBSERVATIONS, version=archive.first.catalog_sha256)
    assert recorded.reads == _keys(archive.first, OBSERVATIONS)[:1]


# Least privilege and the R2 archive ------------------------------------------------------------


@pytest.fixture
def r2(monkeypatch: pytest.MonkeyPatch, archive: Archive) -> R2Built:
    return record_r2(monkeypatch, archive.root)


def _r2_client(root: Path, settings: dict[str, str], **options: Any) -> DataClient:
    return DataClient(cache=_config(root), archive=ArchiveLocation.r2(settings=settings), **options)


def test_the_r2_archive_is_read_with_bounded_gets_under_the_curated_prefix(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, READ_SETTINGS)
    result = client.load(COUNTS, version=archive.first.catalog_sha256)
    (adapter,) = r2.adapters
    assert adapter["bucket"] == "example-bucket" and adapter["key_prefix"] == "research/curated"
    assert r2.gets == [f"research/curated/{key}" for key in _keys(archive.first, COUNTS)]
    assert r2.lists == []
    for body, key in zip(r2.bodies, _keys(archive.first, COUNTS), strict=True):
        # Never more than the declared length and one byte more; every body is closed.
        assert body.returned == (archive.root / key).stat().st_size
        assert all(0 < size <= 1024 * 1024 for size in body.requested)
        assert body.closed
    record = result.records[0]
    assert (record.transport, record.provider_id, record.least_privilege) == (
        "archive",
        "cloudflare-r2",
        True,
    )
    # Cached now: no adapter, no request.
    hit = client.load(COUNTS, version=archive.first.catalog_sha256)
    assert len(r2.adapters) == 1 and len(r2.gets) == 2
    assert hit.records[0].least_privilege is None and hit.records[0].provider_id == "local"


def test_the_publisher_pair_is_used_and_reported_as_not_least_privilege(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, PUBLISHER_SETTINGS)
    result = client.load(COUNTS, version=archive.first.catalog_sha256)
    assert result.records[0].least_privilege is False
    assert result.describe()["metadata"]["least_privilege"] is False  # type: ignore[index]


def test_requiring_least_privilege_refuses_the_publisher_pair_before_any_request(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, PUBLISHER_SETTINGS, require_least_privilege=True)
    with pytest.raises(PolicyRefused, match="least privilege is required") as raised:
        client.load(COUNTS, version=archive.first.catalog_sha256)
    assert "DPL_CURATED_ACCESS_KEY_ID" in str(raised.value)
    assert PUBLISHER_SECRET not in str(raised.value)
    with pytest.raises(PolicyRefused, match="least privilege is required"):
        client.list()
    assert r2.adapters == [] and r2.gets == [] and r2.lists == []
    # The read-only pair passes, and a cache hit needs no credential at all.
    reader = _r2_client(tmp_path, READ_SETTINGS, require_least_privilege=True)
    assert reader.load(COUNTS, version=archive.first.catalog_sha256).records[0].least_privilege
    assert client.load(COUNTS, version=archive.first.catalog_sha256).records[0].from_cache


def test_requiring_least_privilege_from_the_environment(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    environ = {
        **PUBLISHER_SETTINGS,
        "DATA_PLATFORM_CACHE_DIR": str(tmp_path / "cache"),
        "DATA_PLATFORM_ARCHIVE": "r2",
        "DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE": "1",
    }
    client = DataClient.from_env(environ)
    assert client.require_least_privilege is True
    with pytest.raises(PolicyRefused, match="least privilege is required"):
        client.load(COUNTS, version=archive.first.catalog_sha256)
    assert r2.adapters == [] and r2.gets == []


@pytest.mark.parametrize(
    ("settings", "names"),
    [
        ({}, "missing DPL_CURATED_BUCKET, DPL_CURATED_ENDPOINT"),
        (
            {**READ_SETTINGS, "DPL_CURATED_READ_SECRET_ACCESS_KEY": ""},
            "missing DPL_CURATED_READ_SECRET_ACCESS_KEY",
        ),
        ({**READ_SETTINGS, "DPL_CURATED_ENDPOINT": "https://example.org/?token=x"}, "invalid"),
        (
            {
                "DPL_CURATED_BUCKET": "example-bucket",
                "DPL_CURATED_ENDPOINT": READ_SETTINGS["DPL_CURATED_ENDPOINT"],
                "AWS_ACCESS_KEY_ID": "5" * 32,
                "AWS_SECRET_ACCESS_KEY": "6" * 64,
            },
            "missing DPL_CURATED_READ_ACCESS_KEY_ID",
        ),
        (
            {**READ_SETTINGS, "DPL_CURATED_BUCKET": "", "DPL_S3_BUCKET": "example-bucket"},
            "missing DPL_CURATED_BUCKET",
        ),
    ],
    ids=["nothing", "half a pair", "invalid endpoint", "legacy credentials", "legacy bucket"],
)
def test_an_unusable_role_names_settings_never_values_and_requests_nothing(
    tmp_path: Path, archive: Archive, r2: R2Built, settings: dict[str, str], names: str
) -> None:
    client = _r2_client(tmp_path, settings)
    with pytest.raises(
        ResolutionError, match="role of the curated archive is not usable"
    ) as raised:
        client.load(COUNTS, version=archive.first.catalog_sha256)
    message = str(raised.value)
    assert names in message
    assert isinstance(raised.value.__cause__, ConfigurationError)
    for value in settings.values():
        if len(value) > 20:
            assert value not in message
    assert "token=x" not in message
    assert r2.adapters == [] and r2.gets == []


def test_an_r2_failure_is_one_get_and_its_error_shows_no_credential_or_signed_url(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    catalogue = _keys(archive.first, COUNTS)[0]
    r2.errors[catalogue] = ServiceError(
        "InternalError",
        f"GET https://example-bucket.example.org/{catalogue}?X-Amz-Signature=abc123"
        f"&X-Amz-Credential=1111 failed for secret {SECRET} with token=example-token",
    )
    client = _r2_client(tmp_path, READ_SETTINGS)
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        client.load(COUNTS, version=archive.first.catalog_sha256)
    message = str(raised.value)
    for leaked in ("X-Amz", "abc123", SECRET, "example-token", "example.org", "example-bucket"):
        assert leaked not in message
    assert raised.value.locations[-1] == "archive (curated-read role)"
    assert r2.gets == [f"research/curated/{catalogue}"]
    assert "archive (curated-read role)" in repr(raised.value.locations)
    assert _files(tmp_path / "cache") == {}


def test_an_r2_object_with_another_length_is_refused_before_its_body_is_read(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    _, table = _keys(archive.first, COUNTS)
    r2.lengths[table] = archive.first.size(COUNTS) + 1
    client = _r2_client(tmp_path, READ_SETTINGS)
    with pytest.raises(VerificationFailed, match="declares"):
        client.load(COUNTS, version=archive.first.catalog_sha256)
    assert r2.bodies[-1].requested == [] and r2.bodies[-1].closed
    assert len(r2.gets) == 2


def test_r2_bytes_that_differ_are_refused_and_never_cached(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    _, table = _keys(archive.first, COUNTS)
    payload = bytearray((archive.root / table).read_bytes())
    payload[10] ^= 1
    r2.served[table] = bytes(payload)
    client = _r2_client(tmp_path, READ_SETTINGS)
    with pytest.raises(VerificationFailed, match="nothing was stored"):
        client.load(COUNTS, version=archive.first.catalog_sha256)
    assert len(r2.gets) == 2 and r2.bodies[-1].returned <= len(payload) + 1
    assert not client.cache.path(EntryKind.PARQUET, archive.first.parquet(COUNTS)).exists()


def test_the_r2_archive_is_listed_once_per_catalogue_version_namespace(
    tmp_path: Path, archive: Archive, r2: R2Built
) -> None:
    client = _r2_client(tmp_path, READ_SETTINGS)
    found = client.list()
    assert {item.version for item in found} == {
        archive.first.catalog_sha256,
        archive.second.catalog_sha256,
    }
    assert r2.lists == [f"research/curated/catalog/v{number}" for number in (1, 2, 3)]
    assert sorted(r2.gets) == sorted(
        f"research/curated/catalog/v2/{published.catalog_sha256}.json"
        for published in (archive.first, archive.second)
    )
    assert len(r2.adapters) == 1


def test_an_archive_location_never_shows_its_settings(tmp_path: Path) -> None:
    location = ArchiveLocation.r2(
        settings=READ_SETTINGS, endpoint=READ_SETTINGS["DPL_CURATED_ENDPOINT"]
    )
    assert SECRET not in repr(location) and "r2.cloudflarestorage.com" not in repr(location)
    assert location.label == "archive (curated-read role)"
    assert ArchiveLocation.local(tmp_path).label == f"archive {tmp_path}"


@pytest.mark.parametrize(
    "build",
    [
        lambda root: ArchiveLocation("local"),
        lambda root: ArchiveLocation("local", directory=root, bucket="example-bucket"),
        lambda root: ArchiveLocation("r2", directory=root),
        lambda root: ArchiveLocation("s3"),  # type: ignore[arg-type]
        lambda root: ArchiveLocation.r2(bucket=""),
        lambda root: ArchiveLocation.local(1),  # type: ignore[arg-type]
    ],
)
def test_an_archive_location_is_one_kind_with_its_own_fields(tmp_path: Path, build: Any) -> None:
    with pytest.raises((TypeError, ValueError)):
        build(tmp_path)


# Configuration from the environment ----------------------------------------------------------


def test_from_env_defaults_to_canonical_with_no_archive(tmp_path: Path) -> None:
    client = DataClient.from_env({"DATA_PLATFORM_CACHE_DIR": str(tmp_path)})
    assert client.policy is Policy.CANONICAL and client.archive is None
    assert client.require_least_privilege is False and client.raw.transport is None
    assert client.cache.config.raw_dir == tmp_path / "raw"
    assert client.cache.config.curated_dir == tmp_path / "curated"


def test_from_env_reads_the_documented_variables(tmp_path: Path) -> None:
    environ = {
        "DATA_PLATFORM_CACHE_DIR": str(tmp_path / "base"),
        "DATA_PLATFORM_RAW_CACHE": str(tmp_path / "raw"),
        "DATA_PLATFORM_CURATED_CACHE": str(tmp_path / "research"),
        "DATA_PLATFORM_ARCHIVE": "local",
        "DATA_PLATFORM_ARCHIVE_ROOT": str(tmp_path / "archive"),
        "DATA_PLATFORM_POLICY": "offline",
        "DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE": "true",
    }
    client = DataClient.from_env(environ)
    assert client.cache.config.raw_dir == tmp_path / "raw"
    assert client.cache.config.curated_dir == tmp_path / "research"
    assert client.archive == ArchiveLocation.local(tmp_path / "archive")
    assert client.policy is Policy.OFFLINE and client.require_least_privilege is True
    assert DataClient.from_env(environ, policy="canonical").policy is Policy.CANONICAL
    registry = RawTransportFactory.registry()
    assert DataClient.from_env(environ, raw_transport=registry).raw.transport is registry


def test_from_env_passes_its_settings_to_the_r2_role(tmp_path: Path) -> None:
    environ = {**READ_SETTINGS, "DATA_PLATFORM_ARCHIVE": "r2"}
    client = DataClient.from_env(environ)
    assert client.archive is not None and client.archive.kind == "r2"
    assert client.archive.settings is environ


@pytest.mark.parametrize(
    ("environ", "missing", "invalid"),
    [
        ({"DATA_PLATFORM_ARCHIVE": "s3"}, (), ("DATA_PLATFORM_ARCHIVE",)),
        ({"DATA_PLATFORM_ARCHIVE": "local"}, ("DATA_PLATFORM_ARCHIVE_ROOT",), ()),
        ({"DATA_PLATFORM_ARCHIVE_ROOT": "/srv/archive"}, ("DATA_PLATFORM_ARCHIVE",), ()),
        (
            {"DATA_PLATFORM_ARCHIVE": "r2", "DATA_PLATFORM_ARCHIVE_ROOT": "/srv/archive"},
            (),
            ("DATA_PLATFORM_ARCHIVE_ROOT",),
        ),
        (
            {"DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE": "yes-please"},
            (),
            ("DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE",),
        ),
    ],
)
def test_from_env_names_a_bad_setting_and_never_its_value(
    tmp_path: Path, environ: dict[str, str], missing: tuple[str, ...], invalid: tuple[str, ...]
) -> None:
    with pytest.raises(ConfigurationError) as raised:
        DataClient.from_env({"DATA_PLATFORM_CACHE_DIR": str(tmp_path), **environ})
    assert raised.value.missing == missing and raised.value.invalid == invalid
    for value in environ.values():
        assert value not in str(raised.value) or value in ("local", "r2")


def test_from_env_refuses_policies_it_does_not_implement(tmp_path: Path) -> None:
    with pytest.raises(PolicyNotSupported):
        DataClient.from_env(
            {"DATA_PLATFORM_CACHE_DIR": str(tmp_path), "DATA_PLATFORM_POLICY": "remote"}
        )
    with pytest.raises(PolicyRefused, match="Unknown retrieval policy"):
        DataClient.from_env(
            {"DATA_PLATFORM_CACHE_DIR": str(tmp_path), "DATA_PLATFORM_POLICY": "Offline"}
        )
    empty = DataClient.from_env(
        {"DATA_PLATFORM_CACHE_DIR": str(tmp_path), "DATA_PLATFORM_POLICY": " "}
    )
    assert empty.policy is Policy.CANONICAL


def test_the_constructor_checks_its_arguments(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match="CacheConfig or a Cache"):
        DataClient(cache=tmp_path)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="ArchiveLocation"):
        DataClient(cache=_config(tmp_path), archive=tmp_path)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="require_least_privilege is a bool"):
        DataClient(cache=_config(tmp_path), require_least_privilege=1)  # type: ignore[arg-type]
    shared = Cache(_config(tmp_path))
    client = DataClient(cache=shared)
    assert client.cache is shared and client.raw.cache is shared


# Outputs ----------------------------------------------------------------------------------------


def test_load_projects_filters_and_converts(tmp_path: Path, archive: Archive) -> None:
    client = _client(tmp_path, archive.root)
    version = archive.first.catalog_sha256
    records = client.load(
        COUNTS,
        version=version,
        columns=["region", "count"],
        filters=[("year", "==", 2020), ("region", "in", ["north", "west"])],
        output="records",
    )
    assert records.value == [{"region": "north", "count": 3}]
    table = client.load(COUNTS, version=version).value
    assert isinstance(table, pa.Table) and table.column_names == ["region", "year", "count"]
    batches = client.load(COUNTS, version=version, output="batches").value
    assert pa.Table.from_batches(batches).equals(table)
    frame = client.load(COUNTS, version=version, output="pandas").value
    assert len(frame) == 3
    polars_frame = client.load(COUNTS, version=version, columns=["year"], output="polars").value
    assert polars_frame.columns == ["year"]
    path = client.load(COUNTS, version=version, output="path")
    assert path.value == client.cache.path(EntryKind.PARQUET, archive.first.parquet(COUNTS))
    assert path.records[0].artifact_sha256 == archive.first.parquet(COUNTS)


def test_the_path_output_takes_no_columns_or_filters(tmp_path: Path, archive: Archive) -> None:
    client = _client(tmp_path, archive.root)
    with pytest.raises(ValueError, match="path output is the whole verified file"):
        client.load(COUNTS, version=archive.first.catalog_sha256, columns=["year"], output="path")


@pytest.mark.parametrize(
    ("columns", "filters"),
    [(["nope"], []), (["year"], [("nope", "==", 1)])],
    ids=["column", "filter"],
)
def test_an_unknown_column_is_refused_before_the_table_is_fetched(
    tmp_path: Path, archive: Archive, recorded: Recorded, columns: list[str], filters: Any
) -> None:
    client = _client(tmp_path, archive.root)
    with pytest.raises(ResolutionError, match="has no column 'nope'; nothing was fetched"):
        client.load(COUNTS, version=archive.first.catalog_sha256, columns=columns, filters=filters)
    assert recorded.reads == _keys(archive.first, COUNTS)[:1]


def test_a_filter_value_the_column_cannot_hold_is_a_selection_error(
    tmp_path: Path, archive: Archive
) -> None:
    client = _client(tmp_path, archive.root)
    with pytest.raises(SelectionError):
        client.load(COUNTS, version=archive.first.catalog_sha256, filters=[("year", "==", "x")])


@pytest.mark.parametrize("library", ["pandas", "polars"])
def test_a_missing_extra_is_reported_before_anything_is_read(
    tmp_path: Path,
    archive: Archive,
    recorded: Recorded,
    monkeypatch: pytest.MonkeyPatch,
    library: str,
) -> None:
    monkeypatch.setitem(__import__("sys").modules, library, None)
    client = _client(tmp_path, archive.root)
    with pytest.raises(DependencyError, match=f"needs the {library} extra"):
        client.load(COUNTS, version=archive.first.catalog_sha256, output=library)  # type: ignore[arg-type]
    assert recorded.stores == [] and recorded.reads == []


def test_bad_arguments_are_refused_before_anything_is_read(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root)
    version = archive.first.catalog_sha256
    with pytest.raises(ValueError, match="output is one of"):
        client.load(COUNTS, version=version, output="sql")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        client.load(COUNTS, version=version, columns="year")
    with pytest.raises(ValueError):
        client.load(COUNTS, version=version, filters=[("year", "LIKE", 1)])  # type: ignore[list-item]
    with pytest.raises(ValueError, match="batch_size"):
        client.stream(COUNTS, version=version, batch_size=0)
    assert recorded.stores == [] and recorded.reads == []


def test_stream_yields_verified_record_batches(tmp_path: Path, archive: Archive) -> None:
    client = _client(tmp_path, archive.root)
    result = client.stream(
        COUNTS, version=archive.first.catalog_sha256, columns=["count"], batch_size=2
    )
    batches = list(result.value)
    assert [batch.num_rows for batch in batches] == [2, 1]
    assert pa.Table.from_batches(batches).column("count").to_pylist() == [3, 5, 4]
    assert result.records[0].transport == "archive" and result.records[0].verified


# Discovery -------------------------------------------------------------------------------------


def test_list_and_search_go_through_the_lakehouse_catalogue(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root)
    found = client.list()
    assert len(found) == 4 and all(isinstance(item, DatasetVersion) for item in found)
    assert [item.version for item in found] == sorted(item.version for item in found)
    assert recorded.listings == ["catalog/v1/", "catalog/v2/", "catalog/v3/"]
    assert len(recorded.stores) == 1
    assert sorted(recorded.reads) == sorted(
        f"catalog/v2/{published.catalog_sha256}.json"
        for published in (archive.first, archive.second)
    )
    assert {item.dataset_id for item in client.list(column="region")} == {COUNTS}
    assert {item.dataset_id for item in client.list(source="example", layer="silver")} == {
        COUNTS,
        OBSERVATIONS,
    }
    assert client.list(layer="gold") == () and client.list(source="other") == ()
    (item,) = [entry for entry in found if entry.dataset_id == OBSERVATIONS][:1]
    assert item.describe()["dataset_id"] == OBSERVATIONS and item.columns == ("year", "value")
    assert {entry.dataset_id for entry in client.search("example.observations")} == {OBSERVATIONS}
    assert len(client.search("observations", column="count")) == 2
    # The catalogues are cached: offline discovery reads the cache alone.
    reads = len(recorded.reads)
    assert client.list(policy="offline") == found
    assert len(recorded.reads) == reads


def test_search_and_list_check_their_arguments(tmp_path: Path) -> None:
    client = _client(tmp_path, None)
    with pytest.raises(ValueError, match="nonempty string"):
        client.search(" ")
    with pytest.raises(TypeError, match="Unknown search filter 'year'"):
        client.search("example", year="2020")
    with pytest.raises(TypeError, match="layer is a nonempty string"):
        client.list(layer="")


def test_describe_reads_only_the_catalogue(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root)
    record = client.describe(COUNTS, version=archive.first.catalog_sha256)
    assert record["dataset_id"] == COUNTS
    assert record["parquet_sha256"] == archive.first.parquet(COUNTS)
    assert record["catalog_sha256"] == archive.first.catalog_sha256
    assert recorded.reads == _keys(archive.first, COUNTS)[:1]


def test_a_cached_catalogue_the_lakehouse_cannot_read_fails_discovery(tmp_path: Path) -> None:
    client = _client(tmp_path, None)
    payload = b'{"schema_version":9}\n'
    import hashlib

    digest = hashlib.sha256(payload).hexdigest()
    client.cache.store(EntryKind.CATALOGUE_V2, digest, len(payload), io.BytesIO(payload))
    with pytest.raises(ResolutionError, match="could not be read"):
        client.list()
    with pytest.raises(ResolutionError, match="not a catalogue the lakehouse reads"):
        client.load(OBSERVATIONS, version=digest)


# The raw facade --------------------------------------------------------------------------------


def test_raw_is_the_raw_facade_over_the_same_cache_policy_and_transport(tmp_path: Path) -> None:
    registry = RawTransportFactory.registry()
    client = DataClient(cache=_config(tmp_path), raw_transport=registry, policy="offline")
    assert isinstance(client.raw, RawFiles)
    assert client.raw.cache is client.cache and client.raw.transport is registry
    assert client.raw.policy is Policy.OFFLINE
    with pytest.raises(NotInCache):
        client.raw.resolve("0" * 64, 1)


# Partitioned tables (tests/test_partitions.py has the rules) ------------------------------------


def test_tables_reads_partitioned_tables_through_the_same_client(
    tmp_path: Path, archive: Archive, recorded: Recorded
) -> None:
    client = _client(tmp_path, archive.root, policy="offline")
    assert isinstance(client.tables, Tables) and client.tables is client.tables
    assert client.tables.client is client
    # The client's policy, cache and archive: offline constructs nothing, and a miss is
    # NotInCache from the client's cache.
    with pytest.raises(NotInCache) as raised:
        client.tables.partitions("example.measurements", version="0" * 64, partition_set="1" * 64)
    assert raised.value.locations == (f"cache {tmp_path.resolve() / 'cache' / 'curated'}",)
    assert recorded.stores == [] and recorded.reads == []
    # A call may name another policy; the archive here holds no partitioned catalogue.
    with pytest.raises(ResolutionError, match="no other location is tried"):
        client.tables.partitions(
            "example.measurements", version="0" * 64, partition_set="1" * 64, policy="canonical"
        )
    assert recorded.reads == [f"catalog/v3/{'0' * 64}.json"] and len(recorded.stores) == 1
    with pytest.raises(TypeError, match="through a DataClient"):
        Tables(object())  # type: ignore[arg-type]


def test_the_module_reads_archives_only_through_its_store_types() -> None:
    assert client_module.ARCHIVE_ROLE.value == "curated-read"
    assert client_module.LOCAL_PROVIDER == "local"
