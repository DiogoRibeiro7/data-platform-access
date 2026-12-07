"""Byte-equality with data-platform-lab's caches at the source commit.

A cache the lab populated must be read by access as it is, with no download: the raw cache of
``research/raw.py`` (``RawResolver``) and the curated cache of ``research/catalog.py``
(``DataCatalog``), whose directories ``DATA_PLATFORM_RAW_CACHE`` and
``DATA_PLATFORM_CURATED_CACHE`` can name. The tree under ``fixtures/lab_cache_d8ad4d5`` was
written by the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``,
with DataExcept 1.2.0, data-platform-core v0.2.0 and data-platform-connectors v0.1.0), on
Python 3.11, 3.12, 3.13 and 3.14, which wrote identical trees:

* ``RawResolver(<cache>/raw, mirror_factory=...).resolve(RawPin(sha256, size))`` for two
  example objects (a three-line CSV and an empty file), served by an in-memory mirror;
* ``publish_catalogue`` of a v2 generic Silver catalogue (one table) and of a v1 ``ons-pay``
  catalogue (three tables) into a ``LocalBlobStore`` archive, then
  ``DataCatalog(<cache>/curated, store=archive).list()`` and ``.load(entry.pin())`` of one
  table from each.

The relative paths, sizes and SHA-256s, the temporary names the lab hard-linked from, and the
outputs of the lab's key functions were frozen from that run. All inputs are neutral examples;
the Parquet artifacts are opaque example bytes, as the caches never parse them. No test here
runs the lab, and none touches the network: sockets are blocked.
"""

from __future__ import annotations

import hashlib
import io
import os
import re
import shutil
import socket
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import BinaryIO

import pytest

from data_platform_access.cache import (
    MAX_ARTIFACT_BYTES,
    MAX_MANIFEST_BYTES,
    Cache,
    CacheConfig,
    EntryKind,
    Fetcher,
)
from data_platform_access.errors import VerificationFailed
from data_platform_access.policy import Policy

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "lab_cache_d8ad4d5"

# (path relative to the cache directory, size, SHA-256), as the lab wrote them.
LAB_FILES: list[tuple[str, int, str]] = [
    (
        "curated/catalog/v1/8f19378bfd3a4bce1342d0d3cc5e6397a10d5944fb9b4a912095880aeaaa97f2.json",
        3528,
        "8f19378bfd3a4bce1342d0d3cc5e6397a10d5944fb9b4a912095880aeaaa97f2",
    ),
    (
        "curated/catalog/v2/10d1596a8204fd2e23b1563e54a696e32eb5b317cfbe95d9d603d1d628ec010f.json",
        1686,
        "10d1596a8204fd2e23b1563e54a696e32eb5b317cfbe95d9d603d1d628ec010f",
    ),
    (
        "curated/parquet/v1/0dd6adae9783bcb3ff7d598d642283f32751c06d5d3b2bedd48574220019b711.parquet",
        37,
        "0dd6adae9783bcb3ff7d598d642283f32751c06d5d3b2bedd48574220019b711",
    ),
    (
        "curated/parquet/v1/5d31241e4367e274c952a26a04c77211402d5df2ebeb5621c425e567a7b9907d.parquet",
        38,
        "5d31241e4367e274c952a26a04c77211402d5df2ebeb5621c425e567a7b9907d",
    ),
    (
        "raw/sha256/944e249cff502e6a4719dfbfc1aec72896b41fb5bc1bb6fdac6da05f4cbadc07",
        29,
        "944e249cff502e6a4719dfbfc1aec72896b41fb5bc1bb6fdac6da05f4cbadc07",
    ),
    (
        "raw/sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        0,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    ),
]

# The lab's key functions for the identity "a" * 64: RawPin.key, catalog._catalog_key (v1 and
# generic=True), partitioned._manifest_key and catalog._artifact_key.
LAB_KEYS: dict[EntryKind, str] = {
    EntryKind.RAW: "sha256/" + "a" * 64,
    EntryKind.CATALOGUE_V1: "catalog/v1/" + "a" * 64 + ".json",
    EntryKind.CATALOGUE_V2: "catalog/v2/" + "a" * 64 + ".json",
    EntryKind.CATALOGUE_V3: "catalog/v3/" + "a" * 64 + ".json",
    EntryKind.PARQUET: "parquet/v1/" + "a" * 64 + ".parquet",
}

# catalog.MAX_MANIFEST and catalog.MAX_ARTIFACT.
LAB_MAX_MANIFEST = 1048576
LAB_MAX_ARTIFACT = 67108864

# The temporary files the lab hard-linked each entry from, in the entry's own directory:
# RawResolver uses tempfile.NamedTemporaryFile(dir=...) (prefix "tmp"), the catalogue
# tempfile.mkstemp(prefix=".research-", dir=...). Observed names, then the pattern they follow.
LAB_TEMPORARY_NAMES: dict[str, list[str]] = {
    "raw/sha256": ["tmp3iiigo26", "tmpssbgyikw"],
    "curated/catalog/v1": [".research-m69gg3xa"],
    "curated/catalog/v2": [".research-vmuglrsd"],
    "curated/parquet/v1": [".research-4rncolve", ".research-e5pjkjrq"],
}
TEMPORARY_PATTERNS = {"raw": r"tmp[a-z0-9_]{8}", "curated": r"\.research-[a-z0-9_]{8}"}


@pytest.fixture(autouse=True)
def no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every test here is offline: any socket connection or name lookup fails."""

    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("network access in an offline test")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)


def _kind(relative: str) -> EntryKind:
    for kind, key in LAB_KEYS.items():
        directory = key.rsplit("/", 1)[0]
        area = "curated" if kind.curated else "raw"
        if relative.startswith(f"{area}/{directory}/"):
            return kind
    raise AssertionError(relative)


def _tree(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for area in ("raw", "curated")
        for path in sorted((root / area).rglob("*"))
        if path.is_file()
    }


def _copy(destination: Path) -> CacheConfig:
    for area in ("raw", "curated"):
        shutil.copytree(FIXTURE / area, destination / area)
    return CacheConfig(raw_dir=destination / "raw", curated_dir=destination / "curated")


def _never(calls: list[str]) -> Fetcher:
    def refuse() -> AbstractContextManager[tuple[int, BinaryIO]]:
        calls.append("open")
        raise AssertionError("an entry the lab cached was fetched")

    return Fetcher("archive s3://example-bucket/research/curated", refuse)


@contextmanager
def _reader(payload: bytes) -> Iterator[tuple[int, BinaryIO]]:
    yield len(payload), io.BytesIO(payload)


def test_the_frozen_tree_is_what_the_lab_wrote() -> None:
    tree = _tree(FIXTURE)
    assert sorted(tree) == sorted(path for path, _, _ in LAB_FILES)
    for path, size, digest in LAB_FILES:
        assert len(tree[path]) == size, path
        assert hashlib.sha256(tree[path]).hexdigest() == digest, path


def test_access_keys_are_the_lab_keys() -> None:
    for kind, key in LAB_KEYS.items():
        assert kind.key("a" * 64) == key
    assert (MAX_MANIFEST_BYTES, MAX_ARTIFACT_BYTES) == (LAB_MAX_MANIFEST, LAB_MAX_ARTIFACT)


def test_access_paths_are_the_lab_paths(tmp_path: Path) -> None:
    cache = Cache(CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"))
    for path, _, digest in LAB_FILES:
        kind = _kind(path)
        assert cache.path(kind, digest) == tmp_path.resolve() / path


@pytest.mark.parametrize("policy", [Policy.OFFLINE, Policy.CANONICAL])
def test_access_reads_every_lab_entry_as_a_hit_without_fetching(
    tmp_path: Path, policy: Policy
) -> None:
    cache = Cache(_copy(tmp_path))
    calls: list[str] = []
    for path, size, digest in LAB_FILES:
        kind = _kind(path)
        pinned = None if kind.value.startswith("catalogue") else size
        entry = cache.resolve(kind, digest, pinned, policy=policy, fetcher=_never(calls))
        assert entry.from_cache and entry.size_bytes == size
        assert entry.path == tmp_path.resolve() / path
        assert cache.lookup(kind, digest, size) == entry.path
    assert calls == []
    assert cache.stats.hits == 2 * len(LAB_FILES)
    assert (cache.stats.misses, cache.stats.bytes_fetched) == (0, 0)
    assert _tree(tmp_path) == _tree(FIXTURE)


def test_the_lab_directories_are_reused_through_the_environment(tmp_path: Path) -> None:
    """The plan's example: point the two areas at the lab's own default directories."""
    shutil.copytree(FIXTURE / "raw", tmp_path / "dpl" / "raw")
    shutil.copytree(FIXTURE / "curated", tmp_path / "data-platform-lab" / "research")
    config = CacheConfig.from_env(
        {
            "DATA_PLATFORM_CACHE_DIR": str(tmp_path / "unused"),
            "DATA_PLATFORM_RAW_CACHE": str(tmp_path / "dpl" / "raw"),
            "DATA_PLATFORM_CURATED_CACHE": str(tmp_path / "data-platform-lab" / "research"),
        }
    )
    cache = Cache(config)
    calls: list[str] = []
    for path, size, digest in LAB_FILES:
        kind = _kind(path)
        assert cache.resolve(kind, digest, size, policy="offline", fetcher=_never(calls)).from_cache
    assert calls == [] and not (tmp_path / "unused").exists()
    report = cache.verify()
    assert report.ok and len(report.entries) == len(LAB_FILES)
    usage = cache.usage()
    assert usage.entries == len(LAB_FILES)
    assert usage.size_bytes == sum(size for _, size, _ in LAB_FILES)


def test_access_writes_what_the_lab_reads(tmp_path: Path) -> None:
    """Entries access stores land at the lab's paths with the lab's bytes, nothing else."""
    cache = Cache(CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"))
    source = _tree(FIXTURE)
    for path, size, digest in LAB_FILES:
        payload = source[path]

        def open_payload(payload: bytes = payload) -> AbstractContextManager[tuple[int, BinaryIO]]:
            return _reader(payload)

        entry = cache.resolve(
            _kind(path),
            digest,
            size,
            policy=Policy.CANONICAL,
            fetcher=Fetcher("archive s3://example-bucket/research/curated", open_payload),
        )
        assert not entry.from_cache
    assert _tree(tmp_path) == source
    assert cache.stats.bytes_fetched == sum(size for _, size, _ in LAB_FILES)


def test_access_temporary_names_follow_the_lab(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for directory, names in LAB_TEMPORARY_NAMES.items():
        pattern = TEMPORARY_PATTERNS[directory.split("/", 1)[0]]
        assert all(re.fullmatch(pattern, name) for name in names), directory
    linked: list[tuple[Path, Path]] = []
    link: Callable[..., None] = os.link

    def recording_link(source: str | Path, target: str | Path) -> None:
        linked.append((Path(source), Path(target)))
        link(source, target)

    monkeypatch.setattr(os, "link", recording_link)
    cache = Cache(CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"))
    source = _tree(FIXTURE)
    for path, size, digest in LAB_FILES:
        cache.store(_kind(path), digest, size, io.BytesIO(source[path]))
    assert len(linked) == len(LAB_FILES)
    for temporary, target in linked:
        relative = target.relative_to(tmp_path.resolve()).as_posix()
        area = relative.split("/", 1)[0]
        assert temporary.parent == target.parent
        assert re.fullmatch(TEMPORARY_PATTERNS[area], temporary.name), temporary.name
        assert not temporary.exists()


def test_the_lab_s_leftover_temporary_files_are_reported_not_read(tmp_path: Path) -> None:
    config = _copy(tmp_path)
    for directory, names in LAB_TEMPORARY_NAMES.items():
        for name in names:
            (tmp_path / directory / name).write_bytes(b"partial")
    cache = Cache(config)
    usage = cache.usage()
    temporaries = sum(len(names) for names in LAB_TEMPORARY_NAMES.values())
    assert usage.entries == len(LAB_FILES)
    assert (usage.temporary_files, usage.temporary_bytes) == (temporaries, 7 * temporaries)
    assert usage.other_files == 0
    report = cache.verify()
    assert report.ok and len(report.temporary) == temporaries and report.other == ()
    for path, size, digest in LAB_FILES:
        assert cache.lookup(_kind(path), digest, size) is not None


def test_a_corrupt_lab_entry_fails_closed_as_in_the_lab(tmp_path: Path) -> None:
    """The lab's test_ons_archive_search_pin_and_offline_cache: never silently replaced."""
    cache = Cache(_copy(tmp_path))
    path, size, digest = LAB_FILES[2]
    (tmp_path / path).write_bytes(b"corrupt")
    calls: list[str] = []
    with pytest.raises(VerificationFailed):
        cache.resolve(EntryKind.PARQUET, digest, size, policy="canonical", fetcher=_never(calls))
    assert calls == []
    assert (tmp_path / path).read_bytes() == b"corrupt"


def test_the_network_is_blocked_here() -> None:
    with pytest.raises(AssertionError, match="network access"):
        socket.create_connection(("example.org", 443))
