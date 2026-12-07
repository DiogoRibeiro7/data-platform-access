"""Scenario H: a provider fails, and only an independently accepted location may replace it.

A research project pins a placement catalogue over a published generic Silver base. In one
placement the table is at P1 (canonical) and at P2 (serving, with its own receipt for the same
Parquet bytes); in another it is at P1 only, although P2 holds a byte-identical copy. The
archive also holds another version of the same tables. P1 becomes unavailable in two ways: its
storage loses the object (an error reading it), or the deployment's health input reports it
``unavailable`` (it is refused before anything is built).

Under ``canonical`` either is an explicit error naming the policy and P1, and nothing else is
tried. Under ``preferred`` the table is read from P2 only when the pinned placement lists P2 with
its own matching receipt; without one it fails, and a P2 copy whose bytes do not verify fails as
well. No case reads another version, the table from the archive (the upstream source) or the
registry. Every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from data_platform_lakehouse.archive.catalogue import canonical
from support.curated_archive import (
    COUNTS,
    OBSERVATIONS,
    Published,
    Recorded,
    build_archive,
    record_archive,
)
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    NAMESPACE,
    P1,
    P2,
    Opened,
    artifact_key,
    location,
    placed,
    provider_copy,
    publish_placements,
    record_locations,
    target_settings,
)

from data_platform_access import placements
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import ResolutionError, VerificationFailed
from data_platform_access.placements import PlacementError, TablePlacement
from data_platform_access.router import Health, HealthSource, Router
from data_platform_access.targets import Targets


@dataclass(frozen=True)
class Failure:
    base: Published
    other: Published
    """Another version of the same tables, in the same archive."""
    both: str
    """P1 canonical, P2 serving with its own receipt."""
    only_p1: str
    """P1 canonical; P2 holds a copy but is not listed."""
    p1: Path
    p2: Path
    empty: Path
    """P1's storage after it lost the object."""


@pytest.fixture(scope="module")
def failure(tmp_path_factory: pytest.TempPathFactory) -> Failure:
    root = tmp_path_factory.mktemp("failure")
    base = build_archive(root / "work-0", root / "archive", variant=0)
    other = build_archive(root / "work-1", root / "archive", variant=1)
    assert base.parquet(COUNTS) != other.parquet(COUNTS)
    p1 = provider_copy(base, root / "providers" / P1)
    p2 = provider_copy(base, root / "providers" / P2)
    # P2 also holds the other version: it is never read in place of the pinned one.
    provider_copy(other, p2)
    both = publish_placements(base, placed(base, (P1, "canonical"), (P2, "serving")))
    only_p1 = publish_placements(base, placed(base, (P1, "canonical")))
    empty = root / "providers" / "lost"
    empty.mkdir()
    return Failure(base, other, both, only_p1, p1, p2, empty)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> Opened:
    return record_locations(monkeypatch)


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> Recorded:
    return record_archive(monkeypatch)


def _client(
    root: Path, failure: Failure, providers: dict[str, Path], health: HealthSource | None = None
) -> DataClient:
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(failure.base.archive),
        router=Router(Targets(target_settings(providers)), health=health),
    )


def _catalogue_reads(failure: Failure, version: str) -> list[str]:
    """The archive reads of a first call: the placement catalogue and its base, nothing else."""
    return [placements.key(version), f"catalog/v2/{failure.base.catalog_sha256}.json"]


def _nothing_else_was_read(client: DataClient, failure: Failure, recorded: Recorded) -> None:
    """No table came from the archive, and no other version reached the cache."""
    assert not any(key.startswith("parquet/") for key in recorded.reads)
    assert not any(failure.other.catalog_sha256 in key for key in recorded.reads)
    for dataset in (COUNTS, OBSERVATIONS):
        sha256 = failure.other.parquet(dataset)
        assert not client.cache.path(EntryKind.PARQUET, sha256).exists()
    assert client.raw.transport is None


# Canonical ------------------------------------------------------------------------------------


def test_canonical_with_p1_failing_is_an_error_naming_the_policy_and_p1(
    tmp_path: Path, failure: Failure, opened: Opened, recorded: Recorded
) -> None:
    client = _client(tmp_path, failure, {P1: failure.empty, P2: failure.p2})
    with pytest.raises(ResolutionError) as raised:
        client.load(COUNTS, version=failure.both, policy="canonical")
    error = raised.value
    label = f"location {P1} (canonical, s3/parquet)"
    assert error.policy == "canonical" and label in error.locations
    assert "policy: canonical" in str(error) and label in str(error)
    assert not any(P2 in item for item in error.locations)
    assert isinstance(error.__cause__, FileNotFoundError)
    assert opened.targets == [P1] and [item[0] for item in opened.artifacts] == [P1]
    assert not client.cache.path(EntryKind.PARQUET, failure.base.parquet(COUNTS)).exists()
    assert recorded.reads == _catalogue_reads(failure, failure.both)
    _nothing_else_was_read(client, failure, recorded)


def test_canonical_with_p1_reported_unavailable_is_refused_before_anything_is_built(
    tmp_path: Path, failure: Failure, opened: Opened, recorded: Recorded
) -> None:
    health = {P1: Health.UNAVAILABLE, P2: Health.HEALTHY}
    client = _client(tmp_path, failure, {P1: failure.p1, P2: failure.p2}, health)
    with pytest.raises(ResolutionError, match="reported unavailable") as raised:
        client.load(COUNTS, version=failure.both)
    error = raised.value
    assert error.policy == "canonical"
    assert f"location {P1} (canonical, s3/parquet)" in error.locations
    assert "no other location or version is tried" in str(error)
    assert opened.targets == [] and opened.artifacts == []
    _nothing_else_was_read(client, failure, recorded)


# Preferred ------------------------------------------------------------------------------------


def test_preferred_reads_p2_when_it_has_its_own_matching_receipt(
    tmp_path: Path, failure: Failure, opened: Opened, recorded: Recorded
) -> None:
    client = _client(tmp_path, failure, {P1: failure.empty, P2: failure.p2})
    result = client.load(COUNTS, version=failure.both, policy="preferred")
    (record,) = result.records
    assert (record.provider_id, record.role, record.transport) == (P2, "serving", "archive")
    assert record.artifact_sha256 == failure.base.parquet(COUNTS)
    assert record.catalog_sha256 == failure.both and record.policy == "preferred"
    sha256 = failure.base.parquet(COUNTS)
    # P1 first (both unknown, catalogue order), then P2 after P1 failed.
    assert opened.artifacts == [(P1, sha256), (P2, sha256)]
    reference = client.load(COUNTS, version=failure.base.catalog_sha256, policy="canonical")
    assert result.value.equals(reference.value)
    _nothing_else_was_read(client, failure, recorded)


def test_preferred_skips_p1_reported_unavailable_without_building_it(
    tmp_path: Path, failure: Failure, opened: Opened, recorded: Recorded
) -> None:
    health = {P1: Health.UNAVAILABLE, P2: Health.DEGRADED}
    client = _client(tmp_path, failure, {P1: failure.p1, P2: failure.p2}, health)
    result = client.stream(COUNTS, version=failure.both, policy="preferred")
    (record,) = result.records
    assert record.provider_id == P2
    assert sum(batch.num_rows for batch in result.value) == 3
    assert opened.targets == [P2]
    _nothing_else_was_read(client, failure, recorded)


def test_preferred_fails_when_p2_has_no_receipt_in_the_pinned_placement(
    tmp_path: Path, failure: Failure, opened: Opened, recorded: Recorded
) -> None:
    # P2 holds the same bytes and has a target, but the pinned placement does not list it.
    client = _client(tmp_path, failure, {P1: failure.empty, P2: failure.p2})
    with pytest.raises(ResolutionError) as raised:
        client.load(COUNTS, version=failure.only_p1, policy="preferred")
    error = raised.value
    assert error.policy == "preferred"
    assert f"location {P1} (canonical, s3/parquet)" in error.locations
    assert not any(P2 in item for item in error.locations) and P2 not in str(error)
    assert "No other version is tried" in str(error)
    assert isinstance(error.__cause__, FileNotFoundError)
    assert opened.targets == [P1]
    assert recorded.reads == _catalogue_reads(failure, failure.only_p1)
    _nothing_else_was_read(client, failure, recorded)


def test_preferred_fails_when_p2_s_bytes_do_not_verify(
    tmp_path: Path, failure: Failure, opened: Opened, recorded: Recorded
) -> None:
    # P2's copy is replaced by the other version's bytes under the pinned name.
    tampered = provider_copy(failure.base, tmp_path / "tampered")
    name = artifact_key(failure.base.parquet(COUNTS))
    (tampered / name).write_bytes(
        (failure.p2 / artifact_key(failure.other.parquet(COUNTS))).read_bytes()
    )
    client = _client(tmp_path, failure, {P1: failure.empty, P2: tampered})
    with pytest.raises(ResolutionError) as raised:
        client.load(COUNTS, version=failure.both, policy="preferred")
    error = raised.value
    assert error.policy == "preferred"
    for provider, role in ((P1, "canonical"), (P2, "serving")):
        assert f"location {provider} ({role}, s3/parquet)" in error.locations
    assert "VerificationFailed" in str(error) and "No other version is tried" in str(error)
    assert isinstance(error.__cause__, VerificationFailed)
    assert not client.cache.path(EntryKind.PARQUET, failure.base.parquet(COUNTS)).exists()
    assert len(opened.artifacts) == 2
    _nothing_else_was_read(client, failure, recorded)


def test_a_p2_location_without_a_matching_receipt_is_never_listed(
    tmp_path: Path, failure: Failure, opened: Opened, recorded: Recorded
) -> None:
    base = failure.base
    sha256 = base.parquet(COUNTS)
    # The encoder refuses a receipt for other bytes than the table's ...
    with pytest.raises(PlacementError, match="receipt for other"):
        TablePlacement(
            COUNTS,
            sha256,
            (
                location(P1, sha256),
                location(P2, failure.other.parquet(COUNTS), role="serving"),
            ),
        )
    # ... and so does the client reading a placement catalogue written by hand with one.
    good = placed(base, (P1, "canonical"))
    tables = [table.describe() for table in good]
    counts = next(table for table in tables if table["dataset_id"] == COUNTS)
    assert isinstance(counts["locations"], list)
    counts["locations"].append(
        location(P2, failure.other.parquet(COUNTS), role="serving").describe()
    )
    payload = canonical(
        {
            "schema_version": 4,
            "base": {"namespace": NAMESPACE, "catalog_sha256": base.catalog_sha256},
            "tables": tables,
        }
    )
    identity = placements.identity_of(payload)
    path = base.archive / placements.key(identity)
    path.write_bytes(payload)
    try:
        client = _client(tmp_path, failure, {P1: failure.empty, P2: failure.p2})
        with pytest.raises(ResolutionError, match="was refused") as raised:
            client.load(COUNTS, version=identity, policy="preferred")
    finally:
        path.unlink()
    assert isinstance(raised.value.__cause__, PlacementError)
    assert json.loads(payload)["tables"][0]["locations"][-1]["provider_id"] == P2
    assert opened.targets == [] and opened.artifacts == []
    _nothing_else_was_read(client, failure, recorded)
