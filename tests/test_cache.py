"""The verified cache: configuration, layout, and every rule of ADR 0006 that it enforces.

Each rule has its own section: no silent upstream fallback, no version substitution, no switch
of location after a failure, every read verified, corrupt entries failing closed, atomic writes,
limits before any fetch, and sanitised errors. Every test is offline: sockets are blocked, and
the one location a miss may read is an in-memory :class:`Fetcher` that counts its opens.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import socket
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO

import pytest

from data_platform_access import cache as cache_module
from data_platform_access.cache import (
    CACHE_DIR_VARIABLE,
    CURATED_CACHE_VARIABLE,
    RAW_CACHE_VARIABLE,
    Cache,
    CacheConfig,
    CacheStats,
    EntryKind,
    EntryStatus,
    Fetcher,
)
from data_platform_access.errors import (
    AccessError,
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.policy import Policy

PAYLOAD = b"year,value\n2024,1.5\n2025,2.5\n"
DIGEST = hashlib.sha256(PAYLOAD).hexdigest()
MANIFEST = b'{"schema_version":2}\n'
MANIFEST_DIGEST = hashlib.sha256(MANIFEST).hexdigest()
LOCATION = "archive s3://example-bucket/research/curated"
UNSUPPORTED = (Policy.PREFERRED, Policy.REMOTE, Policy.HYBRID)
"""Policies Cache.resolve refuses; ``local`` reads as ``canonical`` (A10b)."""


@pytest.fixture(autouse=True)
def no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every test here is offline: any socket connection or name lookup fails."""

    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("network access in an offline test")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)


@pytest.fixture
def cache(tmp_path: Path) -> Cache:
    return Cache(CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"))


class Exploding(io.RawIOBase):
    """A stream that fails the test if anything reads it."""

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: object) -> int:
        raise AssertionError("the body was read")


@dataclass
class Location:
    """An in-memory location: what it serves, and how often it was opened and read."""

    payload: bytes = PAYLOAD
    declared: int | None = None
    error: BaseException | None = None
    stream: BinaryIO | None = None
    opens: int = 0
    read: list[int] = field(default_factory=list)

    @contextmanager
    def _open(self) -> Iterator[tuple[int, BinaryIO]]:
        self.opens += 1
        if self.error is not None:
            raise self.error
        stream = self.stream if self.stream is not None else io.BytesIO(self.payload)
        declared = len(self.payload) if self.declared is None else self.declared
        yield declared, stream

    def fetcher(self, location: str = LOCATION) -> Fetcher:
        def opener() -> AbstractContextManager[tuple[int, BinaryIO]]:
            return self._open()

        return Fetcher(location, opener)


def _files(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _put(cache: Cache, kind: EntryKind, digest: str, payload: bytes) -> Path:
    path = cache.path(kind, digest)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


# Configuration --------------------------------------------------------------------------------


def test_from_env_puts_both_areas_in_the_cache_directory(tmp_path: Path) -> None:
    config = CacheConfig.from_env({CACHE_DIR_VARIABLE: str(tmp_path / "cache")})
    assert config.raw_dir == tmp_path / "cache" / "raw"
    assert config.curated_dir == tmp_path / "cache" / "curated"


def test_from_env_overrides_each_area(tmp_path: Path) -> None:
    config = CacheConfig.from_env(
        {
            CACHE_DIR_VARIABLE: str(tmp_path / "cache"),
            RAW_CACHE_VARIABLE: str(tmp_path / "dpl" / "raw"),
        }
    )
    assert config.raw_dir == tmp_path / "dpl" / "raw"
    assert config.curated_dir == tmp_path / "cache" / "curated"
    config = CacheConfig.from_env({CURATED_CACHE_VARIABLE: str(tmp_path / "research")})
    assert config.curated_dir == tmp_path / "research"


def test_from_env_defaults_to_the_user_cache_directory(tmp_path: Path) -> None:
    environ = {CACHE_DIR_VARIABLE: "  ", RAW_CACHE_VARIABLE: ""}
    config = CacheConfig.from_env(environ, home=tmp_path)
    import sys

    base = cache_module._user_cache_dir(environ, tmp_path, sys.platform) / "data-platform"
    assert (config.raw_dir, config.curated_dir) == (base / "raw", base / "curated")
    assert config.max_manifest_bytes == 1024 * 1024
    assert config.max_artifact_bytes == 64 * 1024 * 1024
    assert config.max_raw_bytes is None and config.max_total_bytes is None


@pytest.mark.parametrize(
    ("platform", "environ", "expected"),
    [
        ("linux", {}, ".cache"),
        ("linux", {"XDG_CACHE_HOME": "relative"}, ".cache"),
        ("darwin", {}, "Library/Caches"),
        ("win32", {}, "AppData/Local"),
    ],
)
def test_the_user_cache_directory_follows_the_platform(
    tmp_path: Path, platform: str, environ: dict[str, str], expected: str
) -> None:
    assert cache_module._user_cache_dir(environ, tmp_path, platform) == tmp_path / expected


def test_the_user_cache_directory_honours_xdg_and_localappdata(tmp_path: Path) -> None:
    xdg = str(tmp_path / "xdg")
    assert cache_module._user_cache_dir({"XDG_CACHE_HOME": xdg}, tmp_path, "linux") == Path(xdg)
    local = str(tmp_path / "local")
    assert cache_module._user_cache_dir({"LOCALAPPDATA": local}, tmp_path, "win32") == Path(local)


def test_from_env_expands_the_home_directory() -> None:
    config = CacheConfig.from_env({CACHE_DIR_VARIABLE: "~/dpl-cache"})
    assert config.raw_dir == Path.home() / "dpl-cache" / "raw"


@pytest.mark.parametrize(
    "changes",
    [
        {"max_raw_bytes": 0},
        {"max_manifest_bytes": None},
        {"max_artifact_bytes": -1},
        {"max_total_bytes": True},
        {"max_manifest_bytes": 1.5},
    ],
)
def test_limits_are_positive_integers(tmp_path: Path, changes: dict[str, object]) -> None:
    with pytest.raises(ValueError, match="positive integer"):
        CacheConfig(raw_dir=tmp_path, curated_dir=tmp_path, **changes)  # type: ignore[arg-type]


def test_the_directories_are_paths(tmp_path: Path) -> None:
    with pytest.raises(TypeError):
        CacheConfig(raw_dir=str(tmp_path), curated_dir=tmp_path)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        Cache({"raw_dir": tmp_path})  # type: ignore[arg-type]


def test_nothing_is_created_until_an_entry_is_stored(tmp_path: Path, cache: Cache) -> None:
    assert cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD)) is None
    with pytest.raises(NotInCache):
        cache.resolve(EntryKind.RAW, DIGEST, len(PAYLOAD), policy=Policy.OFFLINE)
    assert cache.usage().entries == 0 and cache.verify().entries == ()
    assert list(tmp_path.iterdir()) == []


def test_cache_from_env_uses_the_config_from_env(tmp_path: Path) -> None:
    cache = Cache.from_env({CACHE_DIR_VARIABLE: str(tmp_path)})
    assert cache.root(EntryKind.RAW) == (tmp_path / "raw").resolve()
    assert cache.root("parquet") == (tmp_path / "curated").resolve()


# Layout ---------------------------------------------------------------------------------------


def test_each_kind_has_its_key_and_area(tmp_path: Path, cache: Cache) -> None:
    keys = {kind: kind.key(DIGEST) for kind in EntryKind}
    assert keys == {
        EntryKind.RAW: f"sha256/{DIGEST}",
        EntryKind.CATALOGUE_V1: f"catalog/v1/{DIGEST}.json",
        EntryKind.CATALOGUE_V2: f"catalog/v2/{DIGEST}.json",
        EntryKind.CATALOGUE_V3: f"catalog/v3/{DIGEST}.json",
        EntryKind.CATALOGUE_V4: f"catalog/v4/{DIGEST}.json",
        EntryKind.PARQUET: f"parquet/v1/{DIGEST}.parquet",
    }
    for kind, key in keys.items():
        area = "curated" if kind.curated else "raw"
        assert cache.path(kind, DIGEST) == tmp_path.resolve() / area / key
        assert cache.location(kind) == f"cache {tmp_path.resolve() / area}"


# No silent upstream fallback ------------------------------------------------------------------


def test_offline_never_opens_a_location(cache: Cache) -> None:
    location = Location()
    with pytest.raises(NotInCache) as raised:
        cache.resolve(
            EntryKind.RAW, DIGEST, len(PAYLOAD), policy="offline", fetcher=location.fetcher()
        )
    assert location.opens == 0
    assert raised.value.policy == "offline"
    assert raised.value.locations == (cache.location(EntryKind.RAW),)
    assert cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD)) is None


def test_canonical_without_a_location_does_not_look_anywhere_else(cache: Cache) -> None:
    with pytest.raises(NotInCache, match="no location was given") as raised:
        cache.resolve(EntryKind.PARQUET, DIGEST, len(PAYLOAD), policy=Policy.CANONICAL)
    assert raised.value.locations == (cache.location(EntryKind.PARQUET),)


def test_canonical_reads_the_cache_then_its_one_location_only_on_a_miss(cache: Cache) -> None:
    location = Location()
    first = cache.resolve(
        EntryKind.RAW, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
    )
    assert (first.from_cache, first.location, first.size_bytes) == (False, LOCATION, len(PAYLOAD))
    assert first.path.read_bytes() == PAYLOAD
    second = cache.resolve(
        EntryKind.RAW, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
    )
    assert second.from_cache and second.path == first.path
    assert second.location == cache.location(EntryKind.RAW)
    assert location.opens == 1
    offline = cache.resolve(EntryKind.RAW, DIGEST, len(PAYLOAD), policy="offline")
    assert offline.from_cache
    assert cache.stats == CacheStats(hits=2, misses=1, bytes_fetched=len(PAYLOAD))


@pytest.mark.parametrize("policy", UNSUPPORTED)
def test_an_unsupported_policy_is_refused_even_for_a_cached_entry(
    cache: Cache, policy: Policy
) -> None:
    _put(cache, EntryKind.RAW, DIGEST, PAYLOAD)
    location = Location()
    with pytest.raises(PolicyNotSupported) as raised:
        cache.resolve(
            EntryKind.RAW, DIGEST, len(PAYLOAD), policy=policy, fetcher=location.fetcher()
        )
    assert raised.value.policy == policy.value and raised.value.locations == ()
    assert location.opens == 0
    assert cache.stats == CacheStats()


@pytest.mark.parametrize("policy", ["Canonical", "OFFLINE", " offline", "latest", ""])
def test_a_policy_name_that_is_not_exact_is_refused(cache: Cache, policy: str) -> None:
    location = Location()
    with pytest.raises(PolicyRefused) as raised:
        cache.resolve(
            EntryKind.RAW, DIGEST, len(PAYLOAD), policy=policy, fetcher=location.fetcher()
        )
    assert not isinstance(raised.value, PolicyNotSupported)
    assert location.opens == 0


# No silent version substitution ---------------------------------------------------------------

NOT_VERSIONS = [
    "latest",
    "main",
    DIGEST[:12],
    DIGEST[:-1],
    DIGEST + "0",
    DIGEST.upper(),
    f" {DIGEST}",
    "",
    None,
    int(DIGEST[:8], 16),
]


@pytest.mark.parametrize("version", NOT_VERSIONS)
def test_a_version_is_a_full_sha256_everywhere(cache: Cache, version: object) -> None:
    location = Location()
    attempts: list[Callable[[], object]] = [
        lambda: EntryKind.RAW.key(version),  # type: ignore[arg-type]
        lambda: cache.path(EntryKind.PARQUET, version),  # type: ignore[arg-type]
        lambda: cache.lookup(EntryKind.RAW, version, 1),  # type: ignore[arg-type]
        lambda: cache.store(EntryKind.RAW, version, 1, io.BytesIO(b"x")),  # type: ignore[arg-type]
        lambda: cache.invalidate(version),  # type: ignore[arg-type]
        lambda: cache.resolve(
            EntryKind.RAW,
            version,  # type: ignore[arg-type]
            1,
            policy="canonical",
            fetcher=location.fetcher(),
        ),
    ]
    for attempt in attempts:
        with pytest.raises(ResolutionError, match="full lowercase SHA-256"):
            attempt()
    assert location.opens == 0


def test_the_pinned_version_is_the_one_returned(cache: Cache) -> None:
    """A location that serves other bytes than the pinned version is refused, not accepted."""
    other = b"year,value\n2024,9.9\n2025,9.9\n"
    location = Location(payload=other)
    with pytest.raises(VerificationFailed, match="nothing was stored"):
        cache.resolve(
            EntryKind.RAW, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
        )
    assert cache.lookup(EntryKind.RAW, hashlib.sha256(other).hexdigest(), len(other)) is None
    assert cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD)) is None


@pytest.mark.parametrize("size", [None, -1, True, 1.0, "29"])
def test_raw_and_parquet_entries_need_their_pinned_size(cache: Cache, size: object) -> None:
    for kind in (EntryKind.RAW, EntryKind.PARQUET):
        with pytest.raises(ResolutionError):
            cache.lookup(kind, DIGEST, size)  # type: ignore[arg-type]


# No switching of location after a failure ----------------------------------------------------


@pytest.mark.parametrize(
    "error", [ConnectionError("reset"), FileNotFoundError("missing"), TimeoutError(), ValueError()]
)
def test_a_failed_location_is_reported_and_nothing_else_is_tried(
    cache: Cache, error: BaseException
) -> None:
    location = Location(error=error)
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        cache.resolve(
            EntryKind.PARQUET, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
        )
    assert raised.value.__cause__ is error
    assert raised.value.locations == (cache.location(EntryKind.PARQUET), LOCATION)
    assert type(error).__name__ in str(raised.value)
    assert location.opens == 1
    assert cache.lookup(EntryKind.PARQUET, DIGEST, len(PAYLOAD)) is None


def test_a_stream_that_fails_midway_stores_nothing_and_is_not_retried(
    tmp_path: Path, cache: Cache
) -> None:
    class Broken(io.RawIOBase):
        def __init__(self) -> None:
            self.calls = 0

        def readable(self) -> bool:
            return True

        def readinto(self, buffer: memoryview) -> int:  # type: ignore[override]
            self.calls += 1
            if self.calls > 1:
                raise OSError("connection lost")
            buffer[:4] = b"year"
            return 4

    location = Location(stream=Broken())  # type: ignore[arg-type]
    with pytest.raises(ResolutionError) as raised:
        cache.resolve(
            EntryKind.RAW, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
        )
    assert isinstance(raised.value.__cause__, OSError)
    assert location.opens == 1
    assert _files(tmp_path) == {}


def test_a_failed_opener_never_builds_a_second_client(cache: Cache) -> None:
    built: list[str] = []

    def opener() -> AbstractContextManager[tuple[int, BinaryIO]]:
        built.append("client")
        raise PermissionError("access denied")

    with pytest.raises(ResolutionError):
        cache.resolve(
            EntryKind.CATALOGUE_V2,
            MANIFEST_DIGEST,
            policy="canonical",
            fetcher=Fetcher(LOCATION, opener),
        )
    assert built == ["client"]


# Every read is hashed and verified -----------------------------------------------------------


def test_every_lookup_rehashes_the_entry(cache: Cache) -> None:
    path = _put(cache, EntryKind.RAW, DIGEST, PAYLOAD)
    assert cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD)) == path
    path.write_bytes(PAYLOAD.replace(b"1.5", b"1.6"))  # same length, other bytes
    with pytest.raises(VerificationFailed):
        cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD))


@pytest.mark.parametrize(
    "stored", [PAYLOAD[:-1], PAYLOAD + b"\n", b"", PAYLOAD.replace(b"\n", b"\r\n")]
)
def test_an_entry_of_the_wrong_length_does_not_verify(cache: Cache, stored: bytes) -> None:
    _put(cache, EntryKind.RAW, DIGEST, stored)
    with pytest.raises(VerificationFailed):
        cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD))


def test_a_pinned_size_that_differs_from_the_entry_does_not_verify(cache: Cache) -> None:
    _put(cache, EntryKind.PARQUET, DIGEST, PAYLOAD)
    for size in (len(PAYLOAD) - 1, len(PAYLOAD) + 1, 0):
        with pytest.raises(VerificationFailed):
            cache.lookup(EntryKind.PARQUET, DIGEST, size)


def test_a_catalogue_is_verified_by_its_sha256_within_the_catalogue_limit(tmp_path: Path) -> None:
    config = CacheConfig(raw_dir=tmp_path / "r", curated_dir=tmp_path / "c", max_manifest_bytes=64)
    cache = Cache(config)
    path = _put(cache, EntryKind.CATALOGUE_V1, MANIFEST_DIGEST, MANIFEST)
    assert cache.lookup(EntryKind.CATALOGUE_V1, MANIFEST_DIGEST) == path
    large = b"{" + b" " * 100 + b"}\n"
    _put(cache, EntryKind.CATALOGUE_V2, hashlib.sha256(large).hexdigest(), large)
    with pytest.raises(VerificationFailed):
        cache.lookup(EntryKind.CATALOGUE_V2, hashlib.sha256(large).hexdigest())


def test_an_entry_that_is_not_a_regular_file_does_not_verify(cache: Cache) -> None:
    cache.path(EntryKind.RAW, DIGEST).mkdir(parents=True)
    with pytest.raises(VerificationFailed, match="not a regular file"):
        cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD))


def test_a_symbolic_link_is_not_trusted(tmp_path: Path, cache: Cache) -> None:
    target = tmp_path / "elsewhere"
    target.write_bytes(PAYLOAD)
    link = cache.path(EntryKind.RAW, DIGEST)
    link.parent.mkdir(parents=True)
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("symbolic links are not available")
    with pytest.raises(VerificationFailed, match="not a regular file"):
        cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD))
    assert cache.verify().entries[0].status is EntryStatus.NOT_A_FILE
    assert cache.invalidate(DIGEST) is True
    assert not link.is_symlink() and target.read_bytes() == PAYLOAD


def test_a_directory_leading_outside_the_area_is_refused(tmp_path: Path, cache: Cache) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / DIGEST).write_bytes(PAYLOAD)
    directory = cache.root(EntryKind.RAW) / "sha256"
    directory.parent.mkdir(parents=True)
    try:
        directory.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symbolic links are not available")
    with pytest.raises(VerificationFailed, match="resolves outside its cache directory"):
        cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD))
    with pytest.raises(VerificationFailed, match="resolves outside its cache directory"):
        cache.invalidate(DIGEST)
    assert (outside / DIGEST).read_bytes() == PAYLOAD


def test_fetched_bytes_are_verified_before_they_are_stored(tmp_path: Path, cache: Cache) -> None:
    for payload, declared in ((PAYLOAD[:-1], len(PAYLOAD)), (PAYLOAD + b"x", len(PAYLOAD))):
        location = Location(payload=payload, declared=declared)
        with pytest.raises(VerificationFailed, match="nothing was stored"):
            cache.resolve(
                EntryKind.RAW, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
            )
    assert _files(tmp_path) == {}


def test_a_declared_length_that_differs_from_the_pin_is_refused_unread(cache: Cache) -> None:
    location = Location(declared=len(PAYLOAD) + 1, stream=Exploding())  # type: ignore[arg-type]
    with pytest.raises(VerificationFailed, match="whose pin names"):
        cache.resolve(
            EntryKind.RAW, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
        )


@pytest.mark.parametrize("declared", [-1, "29", None])
def test_a_location_must_declare_a_length(cache: Cache, declared: object) -> None:
    @contextmanager
    def opened() -> Iterator[tuple[object, BinaryIO]]:
        yield declared, io.BytesIO(MANIFEST)

    fetcher = Fetcher(LOCATION, opened)  # type: ignore[arg-type]
    with pytest.raises(ResolutionError, match="declared no valid length"):
        cache.resolve(EntryKind.CATALOGUE_V1, MANIFEST_DIGEST, policy="canonical", fetcher=fetcher)


# A corrupt entry fails closed -----------------------------------------------------------------


def test_a_corrupt_entry_is_not_deleted_refetched_or_replaced(tmp_path: Path, cache: Cache) -> None:
    corrupt = b"corrupt"
    path = _put(cache, EntryKind.PARQUET, DIGEST, corrupt)
    location = Location()
    for policy in (Policy.CANONICAL, Policy.OFFLINE):
        with pytest.raises(
            VerificationFailed, match=r"only Cache\.invalidate removes it"
        ) as raised:
            cache.resolve(
                EntryKind.PARQUET, DIGEST, len(PAYLOAD), policy=policy, fetcher=location.fetcher()
            )
        assert raised.value.locations == (cache.location(EntryKind.PARQUET),)
    with pytest.raises(VerificationFailed):
        cache.store(EntryKind.PARQUET, DIGEST, len(PAYLOAD), io.BytesIO(PAYLOAD))
    assert location.opens == 0
    assert path.read_bytes() == corrupt
    assert _files(tmp_path) == {f"curated/parquet/v1/{DIGEST}.parquet": corrupt}


def test_verify_reports_and_never_repairs(tmp_path: Path, cache: Cache) -> None:
    _put(cache, EntryKind.RAW, DIGEST, PAYLOAD)
    _put(cache, EntryKind.CATALOGUE_V2, MANIFEST_DIGEST, b"tampered")
    cache.path(EntryKind.PARQUET, DIGEST).mkdir(parents=True)
    (cache.root(EntryKind.RAW) / "sha256" / "tmpabcd1234").write_bytes(b"part")
    (cache.root(EntryKind.PARQUET) / "parquet" / "v1" / "notes.txt").write_bytes(b"x")
    before = _files(tmp_path)
    report = cache.verify()
    assert _files(tmp_path) == before
    statuses = {(item.kind, item.status) for item in report.entries}
    assert statuses == {
        (EntryKind.RAW, EntryStatus.VERIFIED),
        (EntryKind.CATALOGUE_V2, EntryStatus.CORRUPT),
        (EntryKind.PARQUET, EntryStatus.NOT_A_FILE),
    }
    assert not report.ok and len(report.failures) == 2
    assert [path.name for path in report.temporary] == ["tmpabcd1234"]
    assert [path.name for path in report.other] == ["notes.txt"]
    described = report.describe()
    assert json.loads(json.dumps(described)) == described and described["ok"] is False
    assert cache.stats == CacheStats()


def test_invalidate_is_the_only_way_an_entry_is_removed(tmp_path: Path, cache: Cache) -> None:
    _put(cache, EntryKind.PARQUET, DIGEST, b"corrupt")
    _put(cache, EntryKind.RAW, DIGEST, PAYLOAD)
    _put(cache, EntryKind.CATALOGUE_V1, MANIFEST_DIGEST, MANIFEST)
    assert cache.invalidate(DIGEST) is True
    assert _files(tmp_path) == {f"curated/catalog/v1/{MANIFEST_DIGEST}.json": MANIFEST}
    assert cache.invalidate(DIGEST) is False
    location = Location()
    entry = cache.resolve(
        EntryKind.PARQUET, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
    )
    assert entry.path.read_bytes() == PAYLOAD and location.opens == 1


# Atomic writes --------------------------------------------------------------------------------


def test_a_write_is_a_verified_fsynced_temporary_file_then_a_hard_link(
    tmp_path: Path, cache: Cache, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    linked: list[tuple[Path, Path]] = []
    fsync, link = os.fsync, os.link

    def recording_fsync(descriptor: int) -> None:
        events.append("fsync")
        fsync(descriptor)

    def recording_link(source: str | Path, target: str | Path) -> None:
        events.append("link")
        linked.append((Path(source), Path(target)))
        assert Path(source).read_bytes() == PAYLOAD
        assert not Path(target).exists()
        link(source, target)

    monkeypatch.setattr(os, "fsync", recording_fsync)
    monkeypatch.setattr(os, "link", recording_link)
    path = cache.store(EntryKind.RAW, DIGEST, len(PAYLOAD), io.BytesIO(PAYLOAD))
    assert events == ["fsync", "link"]
    ((temporary, target),) = linked
    assert target == path and temporary.parent == path.parent
    assert temporary.name.startswith("tmp") and not temporary.exists()
    assert _files(tmp_path) == {f"raw/sha256/{DIGEST}": PAYLOAD}


def test_an_entry_another_writer_linked_first_is_reverified(
    cache: Cache, monkeypatch: pytest.MonkeyPatch
) -> None:
    link = os.link

    def racing_link(source: str | Path, target: str | Path) -> None:
        Path(target).write_bytes(racer)
        link(source, target)

    monkeypatch.setattr(os, "link", racing_link)
    racer = PAYLOAD
    path = cache.store(EntryKind.RAW, DIGEST, len(PAYLOAD), io.BytesIO(PAYLOAD))
    assert path.read_bytes() == PAYLOAD
    cache.invalidate(DIGEST)
    racer = b"corrupt from another writer"
    with pytest.raises(VerificationFailed):
        cache.store(EntryKind.RAW, DIGEST, len(PAYLOAD), io.BytesIO(PAYLOAD))
    assert path.read_bytes() == racer
    assert sorted(item.name for item in path.parent.iterdir()) == [DIGEST]


def test_an_existing_entry_is_reverified_not_overwritten(cache: Cache) -> None:
    path = _put(cache, EntryKind.RAW, DIGEST, PAYLOAD)
    stat = path.stat()
    assert cache.store(EntryKind.RAW, DIGEST, len(PAYLOAD), io.BytesIO(PAYLOAD)) == path
    assert path.stat().st_ino == stat.st_ino and path.read_bytes() == PAYLOAD


def test_a_failed_write_leaves_no_temporary_file(tmp_path: Path, cache: Cache) -> None:
    for stream in (io.BytesIO(PAYLOAD[:-1]), io.BytesIO(b"x" * len(PAYLOAD))):
        with pytest.raises(VerificationFailed):
            cache.store(EntryKind.CATALOGUE_V3, DIGEST, len(PAYLOAD), stream)
    assert _files(tmp_path) == {}
    assert cache.usage().temporary_files == 0


def test_curated_temporary_files_use_the_lab_prefix(
    cache: Cache, monkeypatch: pytest.MonkeyPatch
) -> None:
    names: list[str] = []
    link = os.link

    def recording_link(source: str | Path, target: str | Path) -> None:
        names.append(Path(source).name)
        link(source, target)

    monkeypatch.setattr(os, "link", recording_link)
    cache.store(EntryKind.PARQUET, DIGEST, len(PAYLOAD), io.BytesIO(PAYLOAD))
    assert len(names) == 1 and names[0].startswith(".research-")


def test_an_empty_object_is_an_entry(cache: Cache) -> None:
    empty = hashlib.sha256(b"").hexdigest()
    path = cache.store(EntryKind.RAW, empty, 0, io.BytesIO(b""))
    assert path.read_bytes() == b"" and cache.lookup(EntryKind.RAW, empty, 0) == path
    with pytest.raises(VerificationFailed):
        cache.store(EntryKind.RAW, empty, 0, io.BytesIO(b"x"))


# Limits are checked before any fetch ----------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "limit"),
    [
        (EntryKind.RAW, "max_raw_bytes"),
        (EntryKind.PARQUET, "max_artifact_bytes"),
        (EntryKind.CATALOGUE_V1, "max_manifest_bytes"),
    ],
)
def test_a_pinned_size_over_its_limit_is_refused_before_opening(
    tmp_path: Path, kind: EntryKind, limit: str
) -> None:
    config = CacheConfig(raw_dir=tmp_path / "r", curated_dir=tmp_path / "c", **{limit: 8})
    cache = Cache(config)
    location = Location()
    with pytest.raises(PolicyRefused, match="nothing was fetched") as raised:
        cache.resolve(kind, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher())
    assert location.opens == 0
    assert raised.value.locations == (cache.location(kind), LOCATION)
    with pytest.raises(PolicyRefused):
        cache.store(kind, DIGEST, len(PAYLOAD), Exploding())  # type: ignore[arg-type]
    assert not (tmp_path / "r").exists() and not (tmp_path / "c").exists()


def test_an_unpinned_catalogue_over_its_limit_is_refused_before_its_body_is_read(
    tmp_path: Path,
) -> None:
    config = CacheConfig(raw_dir=tmp_path / "r", curated_dir=tmp_path / "c", max_manifest_bytes=8)
    cache = Cache(config)
    location = Location(payload=MANIFEST, stream=Exploding())  # type: ignore[arg-type]
    with pytest.raises(PolicyRefused, match="limit"):
        cache.resolve(
            EntryKind.CATALOGUE_V2, MANIFEST_DIGEST, policy="canonical", fetcher=location.fetcher()
        )
    assert location.opens == 1


def test_the_total_budget_refuses_a_new_entry_and_evicts_nothing(tmp_path: Path) -> None:
    budget = len(PAYLOAD) + len(MANIFEST)
    config = CacheConfig(raw_dir=tmp_path / "r", curated_dir=tmp_path / "c", max_total_bytes=budget)
    cache = Cache(config)
    cache.store(EntryKind.CATALOGUE_V1, MANIFEST_DIGEST, len(MANIFEST), io.BytesIO(MANIFEST))
    cache.store(EntryKind.RAW, DIGEST, len(PAYLOAD), io.BytesIO(PAYLOAD))
    other = b"another object"
    location = Location(payload=other)
    with pytest.raises(PolicyRefused, match="budget"):
        cache.resolve(
            EntryKind.RAW,
            hashlib.sha256(other).hexdigest(),
            len(other),
            policy="canonical",
            fetcher=location.fetcher(),
        )
    assert location.opens == 0
    assert cache.usage().entries == 2
    cache.invalidate(DIGEST)
    cache.resolve(
        EntryKind.RAW,
        hashlib.sha256(other).hexdigest(),
        len(other),
        policy="canonical",
        fetcher=location.fetcher(),
    )
    assert location.opens == 1


# Errors are sanitised -------------------------------------------------------------------------


def test_errors_never_show_credentials_or_signed_urls(cache: Cache) -> None:
    secret = "example-secret-0123"
    signed = (
        f"https://reader:{secret}@objects.example.org/research/curated?X-Amz-Credential="
        f"EXAMPLEKEY&X-Amz-Signature={secret}"
    )
    cause = ConnectionError(f"GET {signed} failed with token={secret}")
    location = Location(error=cause)
    with pytest.raises(ResolutionError) as raised:
        cache.resolve(
            EntryKind.PARQUET,
            DIGEST,
            len(PAYLOAD),
            policy="canonical",
            fetcher=location.fetcher(f"archive {signed}"),
        )
    message = str(raised.value)
    assert secret not in message and "EXAMPLEKEY" not in message and "?" not in message
    assert "archive https://objects.example.org/research/curated" in message
    assert raised.value.__cause__ is cause
    assert location.fetcher(f"archive {signed}").location == (
        "archive https://objects.example.org/research/curated"
    )


def test_every_error_raised_here_is_an_access_error(cache: Cache) -> None:
    attempts: tuple[Callable[[], object], ...] = (
        lambda: cache.resolve(EntryKind.RAW, DIGEST, 1, policy="offline"),
        lambda: cache.resolve(EntryKind.RAW, DIGEST, 1, policy="remote"),
        lambda: cache.resolve(EntryKind.RAW, "latest", 1, policy="offline"),
    )
    for attempt in attempts:
        with pytest.raises(AccessError):
            attempt()


def test_a_fetcher_names_its_location(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        Fetcher("  ", Location().fetcher().open)
    with pytest.raises(TypeError):
        Fetcher(LOCATION, "open")  # type: ignore[arg-type]


# Usage and statistics -------------------------------------------------------------------------


def test_usage_counts_entries_temporary_and_other_files(tmp_path: Path, cache: Cache) -> None:
    _put(cache, EntryKind.RAW, DIGEST, PAYLOAD)
    _put(cache, EntryKind.CATALOGUE_V1, MANIFEST_DIGEST, MANIFEST)
    _put(cache, EntryKind.PARQUET, DIGEST, PAYLOAD)
    (cache.root(EntryKind.RAW) / "sha256" / "tmp12345678").write_bytes(b"12")
    (cache.root(EntryKind.PARQUET) / "catalog" / "v1" / ".research-12345678").write_bytes(b"123")
    (cache.root(EntryKind.PARQUET) / "catalog" / "v1" / "README").write_bytes(b"1234")
    usage = cache.usage()
    counts = {item.kind: (item.entries, item.size_bytes) for item in usage.kinds}
    assert counts == {
        EntryKind.RAW: (1, len(PAYLOAD)),
        EntryKind.CATALOGUE_V1: (1, len(MANIFEST)),
        EntryKind.CATALOGUE_V2: (0, 0),
        EntryKind.CATALOGUE_V3: (0, 0),
        EntryKind.CATALOGUE_V4: (0, 0),
        EntryKind.PARQUET: (1, len(PAYLOAD)),
    }
    assert usage.entries == 3
    assert (usage.temporary_files, usage.temporary_bytes) == (1 + 1, 2 + 3)
    assert (usage.other_files, usage.other_bytes) == (1, 4)
    assert usage.size_bytes == 2 * len(PAYLOAD) + len(MANIFEST) + 2 + 3 + 4
    described = usage.describe()
    assert json.loads(json.dumps(described)) == described
    assert cache.stats == CacheStats()


def test_stats_count_hits_misses_and_bytes_fetched(cache: Cache) -> None:
    location = Location()
    assert cache.stats.describe() == {"hits": 0, "misses": 0, "bytes_fetched": 0}
    cache.resolve(
        EntryKind.RAW, DIGEST, len(PAYLOAD), policy="canonical", fetcher=location.fetcher()
    )
    for _ in range(3):
        cache.lookup(EntryKind.RAW, DIGEST, len(PAYLOAD))
    assert cache.stats.describe() == {"hits": 3, "misses": 1, "bytes_fetched": len(PAYLOAD)}
