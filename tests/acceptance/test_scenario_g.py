"""Scenario G: a table relocated to another provider, read through the same research call.

A research project pins a placement catalogue (catalogue schema version 4) over a published
generic Silver base. The old placement lists one location, P1; two newer placements over the same
base add a serving copy at P2, or move the canonical copy to P2 (P1 keeps a serving copy). Every
placement is its own identity; the base catalogue, its identity and its tables' hashes do not
change. The same research call (:func:`research_call`) with each pin returns identical table
bytes and hashes; the old pin still reads from P1, whether or not P2 exists; and the only
difference between the calls is the pin.

P1 and P2 are local directories, read through the object-storage reader's ``local:<directory>``
targets; every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from data_platform_lakehouse.archive.catalogue import parse_manifest
from support.curated_archive import COUNTS, DATASETS, OBSERVATIONS, Published, build_archive
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    P1,
    P2,
    Opened,
    artifact_key,
    placed,
    provider_copy,
    publish_placements,
    record_locations,
    target_settings,
)

from data_platform_access import placements
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.result import Retrieved
from data_platform_access.router import Router
from data_platform_access.targets import Targets


@dataclass(frozen=True)
class Relocation:
    """One base, three placements of it, and the two providers' storage."""

    base: Published
    old: str
    """P1 canonical."""
    added: str
    """P1 canonical, P2 serving."""
    moved: str
    """P2 canonical, P1 serving."""
    p1: Path
    p2: Path


@pytest.fixture(scope="module")
def relocation(tmp_path_factory: pytest.TempPathFactory) -> Relocation:
    root = tmp_path_factory.mktemp("relocation")
    base = build_archive(root / "work", root / "archive")
    p1 = provider_copy(base, root / "providers" / P1)
    p2 = provider_copy(base, root / "providers" / P2)
    old = publish_placements(base, placed(base, (P1, "canonical")))
    added = publish_placements(base, placed(base, (P1, "canonical"), (P2, "serving")))
    moved = publish_placements(base, placed(base, (P2, "canonical"), (P1, "serving")))
    return Relocation(base, old, added, moved, p1, p2)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> Opened:
    return record_locations(monkeypatch)


def _client(root: Path, relocation: Relocation, providers: dict[str, Path]) -> DataClient:
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(relocation.base.archive),
        router=Router(Targets(target_settings(providers))),
    )


def research_call(client: DataClient, version: str) -> Retrieved[Any]:
    """The research project's call: unchanged whichever placement it pins."""
    return client.load(COUNTS, version=version, columns=["region", "count"])


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_each_placement_is_a_new_identity_over_the_unchanged_base(relocation: Relocation) -> None:
    base = relocation.base
    archive = base.archive
    identities = {relocation.old, relocation.added, relocation.moved}
    assert len(identities) == 3 and base.catalog_sha256 not in identities
    raw_base = (archive / f"catalog/v2/{base.catalog_sha256}.json").read_bytes()
    entries = parse_manifest(raw_base, base.catalog_sha256)
    for identity in identities:
        raw = (archive / placements.key(identity)).read_bytes()
        assert hashlib.sha256(raw).hexdigest() == identity
        catalogue = placements.parse(raw, identity, lambda _: entries)
        assert catalogue.base.catalog_sha256 == base.catalog_sha256
        for dataset in DATASETS:
            placement = catalogue.placement(dataset)
            assert placement is not None
            # The table hashes do not change: they are the base's, never copied or altered.
            assert placement.entry.parquet_sha256 == base.parquet(dataset)
            assert placement.entry.catalog_sha256 == base.catalog_sha256
    # The base catalogue is the lakehouse's, unchanged and still read by the lakehouse alone.
    assert hashlib.sha256(raw_base).hexdigest() == base.catalog_sha256
    assert sorted(path.name for path in (archive / "catalog").iterdir()) == ["v2", "v4"]


def test_the_same_call_with_each_pin_returns_identical_bytes_and_hashes(
    tmp_path: Path, relocation: Relocation, opened: Opened
) -> None:
    providers = {P1: relocation.p1, P2: relocation.p2}
    results = {}
    for name in ("old", "added", "moved"):
        version = getattr(relocation, name)
        client = _client(tmp_path / name, relocation, providers)
        result = research_call(client, version)
        path = client.load(COUNTS, version=version, output="path").value
        results[name] = (result, _sha256(path))
    expected = relocation.base.parquet(COUNTS)
    first = results["old"][0].value
    for result, digest in results.values():
        assert digest == expected
        assert result.value.equals(first)
        (record,) = result.records
        assert record.artifact_sha256 == expected and record.verified
    # Under canonical, each pin reads its own canonical location, and nothing else.
    assert [record.provider_id for record in (r.records[0] for r, _ in results.values())] == [
        P1,
        P1,
        P2,
    ]
    assert opened.artifacts == [(P1, expected), (P1, expected), (P2, expected)]


def test_the_old_pin_still_reads_from_p1_even_without_p2(
    tmp_path: Path, relocation: Relocation, opened: Opened
) -> None:
    client = _client(tmp_path, relocation, {P1: relocation.p1})
    result = research_call(client, relocation.old)
    (record,) = result.records
    assert (record.provider_id, record.role, record.transport) == (P1, "canonical", "archive")
    assert record.catalog_sha256 == relocation.old
    assert opened.targets == [P1] and opened.artifacts == [(P1, relocation.base.parquet(COUNTS))]


def test_only_the_pin_changes(tmp_path: Path, relocation: Relocation) -> None:
    providers = {P1: relocation.p1, P2: relocation.p2}
    old = research_call(_client(tmp_path / "old", relocation, providers), relocation.old)
    added = research_call(_client(tmp_path / "added", relocation, providers), relocation.added)
    moved = research_call(_client(tmp_path / "moved", relocation, providers), relocation.moved)
    before = old.records[0].describe()
    after_add = added.records[0].describe()
    after_move = moved.records[0].describe()
    assert {key for key in before if before[key] != after_add[key]} == {"catalog_sha256"}
    # Moving the canonical copy changes the location the call reads, and nothing else.
    assert {key for key in before if before[key] != after_move[key]} == {
        "catalog_sha256",
        "provider_id",
    }
    assert after_move["provider_id"] == P2 and after_move["role"] == "canonical"
    assert old.value.equals(added.value) and old.value.equals(moved.value)


def test_a_second_call_is_served_by_the_cache_and_builds_no_target(
    tmp_path: Path, relocation: Relocation, opened: Opened
) -> None:
    client = _client(tmp_path, relocation, {P1: relocation.p1, P2: relocation.p2})
    first = research_call(client, relocation.added)
    again = research_call(client, relocation.added)
    offline = client.load(
        COUNTS, version=relocation.added, columns=["region", "count"], policy="offline"
    )
    assert opened.targets == [P1]
    for result in (again, offline):
        (record,) = result.records
        assert (record.provider_id, record.transport, record.from_cache) == ("local", "cache", True)
        assert result.value.equals(first.value)


def test_the_pins_read_the_same_bytes_as_the_base_through_its_own_path(
    tmp_path: Path, relocation: Relocation, opened: Opened
) -> None:
    providers = {P1: relocation.p1, P2: relocation.p2}
    through_base = research_call(
        _client(tmp_path / "base", relocation, providers), relocation.base.catalog_sha256
    )
    (record,) = through_base.records
    # The base's own (v2) path reads the archive, as before: no location, no target.
    assert (record.provider_id, record.transport) == ("local", "archive")
    assert opened.targets == [] and opened.artifacts == []
    moved_client = _client(tmp_path / "moved", relocation, providers)
    moved = research_call(moved_client, relocation.moved)
    assert moved.value.equals(through_base.value)
    for dataset in (OBSERVATIONS, COUNTS):
        assert (relocation.p2 / artifact_key(relocation.base.parquet(dataset))).is_file()
    cached = moved_client.cache.path(EntryKind.PARQUET, relocation.base.parquet(COUNTS))
    assert _sha256(cached) == relocation.base.parquet(COUNTS)
