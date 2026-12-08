"""DataClient.verify_placements: content hashes proven against the canonical Parquet.

One location, the canonical one, after the cache; no fallback to a serving copy, no other
version, the first mismatch fails; and ``load`` never runs it.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from support.curated_archive import (
    COUNTS,
    DATASETS,
    OBSERVATIONS,
    PUBLISHER_SETTINGS,
    Published,
    Recorded,
    build_archive,
    record_archive,
    record_r2,
)
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    P1,
    P2,
    Opened,
    location,
    placed,
    provider_copy,
    publish_placements,
    record_locations,
    rows_location,
    table_content,
    target_settings,
)

from data_platform_access import content, placements
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import (
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.placements import TablePlacement
from data_platform_access.policy import Policy
from data_platform_access.result import Retrieved
from data_platform_access.router import Router
from data_platform_access.targets import TARGETS_VARIABLE, Targets, target_variable

WRONG = "d" * 64
"""A content hash no example table has."""


@dataclass(frozen=True)
class Verifiable:
    base: Published
    recorded: str
    """Every table records its content hash; P1 canonical, P2 a serving copy as rows."""
    unrecorded: str
    """No table records a content hash; P1 canonical, P2 serving."""
    wrong_first: str
    """``example.counts`` records a content hash its rows do not have."""
    wrong_last: str
    """``example.observations`` records a content hash its rows do not have."""
    p1: Path
    p2: Path


def _tables(base: Published, wrong: str | None) -> list[TablePlacement]:
    tables = []
    for dataset in DATASETS:
        sha256 = base.parquet(dataset)
        recorded = WRONG if dataset == wrong else table_content(base, dataset)
        located = (location(P1, sha256), rows_location(P2, recorded))
        tables.append(TablePlacement(dataset, sha256, located, recorded))
    return tables


@pytest.fixture(scope="module")
def verifiable(tmp_path_factory: pytest.TempPathFactory) -> Verifiable:
    root = tmp_path_factory.mktemp("verify-placements")
    base = build_archive(root / "work", root / "archive")
    p1 = provider_copy(base, root / "providers" / P1)
    p2 = provider_copy(base, root / "providers" / P2)
    return Verifiable(
        base,
        publish_placements(base, _tables(base, None)),
        publish_placements(base, placed(base, (P1, "canonical"), (P2, "serving"))),
        publish_placements(base, _tables(base, COUNTS)),
        publish_placements(base, _tables(base, OBSERVATIONS)),
        p1,
        p2,
    )


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> Recorded:
    return record_archive(monkeypatch)


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> Opened:
    return record_locations(monkeypatch)


def _config(root: Path, **limits: int) -> CacheConfig:
    return CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated", **limits)


def _router(verifiable: Verifiable, p1: Path | None = None) -> Router:
    return Router(Targets(target_settings({P1: p1 or verifiable.p1, P2: verifiable.p2})))


def _client(
    root: Path,
    verifiable: Verifiable,
    *,
    router: Router | None = None,
    config: CacheConfig | None = None,
    **kwargs: object,
) -> DataClient:
    return DataClient(
        cache=config or _config(root),
        archive=ArchiveLocation.local(verifiable.base.archive),
        router=_router(verifiable) if router is None else router,
        **kwargs,  # type: ignore[arg-type]
    )


def _shown(error: BaseException, *targets: Path) -> None:
    """No provider's target directory is in the error (the client's own cache may be)."""
    text = f"{error} {error!r}"
    for target in targets:
        assert str(target) not in text and target.as_posix() not in text


# Verified, unrecorded, cache first --------------------------------------------------------------


def test_each_recorded_content_hash_is_verified_from_the_canonical_location(
    tmp_path: Path, verifiable: Verifiable, opened: Opened
) -> None:
    base = verifiable.base
    result = _client(tmp_path, verifiable).verify_placements(
        verifiable.recorded, policy="canonical"
    )
    assert result.value == {
        "catalog_sha256": verifiable.recorded,
        "base": {"namespace": "catalog/v2", "catalog_sha256": base.catalog_sha256},
        "policy": "canonical",
        "tables": [
            {
                "dataset_id": dataset,
                "parquet_sha256": base.parquet(dataset),
                "content_sha256": table_content(base, dataset),
                "status": "verified",
            }
            for dataset in DATASETS
        ],
    }
    # One record per table, each a verified read of its canonical Parquet at P1.
    assert [record.dataset_id for record in result.records] == list(DATASETS)
    for record in result.records:
        assert (record.provider_id, record.role, record.transport) == (P1, "canonical", "archive")
        assert (record.verified, record.schema_version, record.policy) == (True, 1, "canonical")
    # The serving copy at P2 is never opened: its rows are not what is being proven.
    assert opened.targets == [P1, P1]
    assert opened.artifacts == [(P1, base.parquet(dataset)) for dataset in DATASETS]


def test_a_catalogue_that_records_no_content_hash_reports_each_table_unrecorded(
    tmp_path: Path, verifiable: Verifiable
) -> None:
    base = verifiable.base
    result = _client(tmp_path, verifiable).verify_placements(verifiable.unrecorded)
    tables = result.value["tables"]
    assert tables == [
        {
            "dataset_id": dataset,
            "parquet_sha256": base.parquet(dataset),
            "content_sha256": table_content(base, dataset),
            "status": "unrecorded",
        }
        for dataset in DATASETS
    ]


def test_the_cache_is_read_first_and_offline_reads_nothing_else(
    tmp_path: Path, verifiable: Verifiable, opened: Opened, recorded: Recorded
) -> None:
    client = _client(tmp_path, verifiable)
    fetched = client.verify_placements(verifiable.recorded)
    targets, reads = list(opened.targets), list(recorded.reads)
    for policy in ("offline", "canonical"):
        again = client.verify_placements(verifiable.recorded, policy=policy)
        assert again.value["tables"] == fetched.value["tables"]
        assert {(record.provider_id, record.transport) for record in again.records} == {
            ("local", "cache")
        }
    assert opened.targets == targets and recorded.reads == reads
    # Offline, a version the cache does not hold is not fetched from anywhere.
    fresh = _client(tmp_path / "fresh", verifiable)
    with pytest.raises(NotInCache) as raised:
        fresh.verify_placements(verifiable.recorded, policy="offline")
    assert raised.value.policy == "offline"
    assert opened.targets == targets and recorded.reads == reads


def test_offline_with_the_catalogue_but_not_a_table_fails_without_reading_on(
    tmp_path: Path, verifiable: Verifiable, opened: Opened
) -> None:
    client = _client(tmp_path, verifiable)
    client.load(COUNTS, version=verifiable.recorded)
    targets = list(opened.targets)
    with pytest.raises(NotInCache):
        client.verify_placements(verifiable.recorded, policy="offline")
    assert opened.targets == targets


def test_without_a_router_only_cached_tables_are_verified(
    tmp_path: Path, verifiable: Verifiable
) -> None:
    root = tmp_path / "shared"
    _client(root, verifiable).verify_placements(verifiable.recorded)
    plain = DataClient(cache=_config(root), archive=ArchiveLocation.local(verifiable.base.archive))
    result = plain.verify_placements(verifiable.recorded)
    tables = result.value["tables"]
    assert isinstance(tables, list)
    assert {table["status"] for table in tables} == {"verified"}
    fresh = DataClient(
        cache=_config(tmp_path / "fresh"), archive=ArchiveLocation.local(verifiable.base.archive)
    )
    with pytest.raises(ResolutionError, match="no router"):
        fresh.verify_placements(verifiable.recorded)


# The first mismatch fails; nothing else is tried ------------------------------------------------


def test_the_first_mismatch_fails_and_no_later_table_is_read(
    tmp_path: Path, verifiable: Verifiable, opened: Opened
) -> None:
    base = verifiable.base
    client = _client(tmp_path, verifiable)
    with pytest.raises(VerificationFailed) as raised:
        client.verify_placements(verifiable.wrong_first)
    error = raised.value
    assert f"records the content_sha256 {WRONG} for {COUNTS}" in str(error)
    assert table_content(base, COUNTS) in str(error)
    assert "(0 table(s) verified before it)" in str(error)
    assert error.policy == "canonical"
    assert error.locations == (
        client.cache.location(EntryKind.PARQUET),
        f"location {P1} (canonical, s3/parquet)",
    )
    # The observations table is never read, and the serving copy is never opened.
    assert opened.artifacts == [(P1, base.parquet(COUNTS))]
    assert P2 not in opened.targets
    _shown(error, verifiable.p1, verifiable.p2)


def test_a_mismatch_after_a_verified_table_still_fails_the_call(
    tmp_path: Path, verifiable: Verifiable, opened: Opened
) -> None:
    with pytest.raises(VerificationFailed) as raised:
        _client(tmp_path, verifiable).verify_placements(verifiable.wrong_last)
    assert "(1 table(s) verified before it)" in str(raised.value)
    assert f"for {OBSERVATIONS}" in str(raised.value)
    assert P2 not in opened.targets


def test_load_never_verifies_content(
    tmp_path: Path, verifiable: Verifiable, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*args: object, **kwargs: object) -> str:
        raise AssertionError("load computed a content hash")

    monkeypatch.setattr(content, "content_sha256_of_parquet", refuse)
    monkeypatch.setattr(content, "parquet_rows", refuse)
    monkeypatch.setattr(content, "verify_rows", refuse)
    client = _client(tmp_path, verifiable)
    # A catalogue that records a wrong content hash still loads: load proves bytes, not rows.
    for dataset in DATASETS:
        result = client.load(dataset, version=verifiable.wrong_first)
        assert result.records[0].content_sha256 is None
    with pytest.raises(AssertionError, match="computed a content hash"):
        client.verify_placements(verifiable.wrong_first)


@pytest.mark.parametrize("pinned", ["recorded", "unrecorded"])
def test_a_failed_canonical_location_is_not_replaced_by_the_serving_copy(
    tmp_path: Path, verifiable: Verifiable, opened: Opened, pinned: str
) -> None:
    # "unrecorded" lists P2 as a byte-identical Parquet copy, which preferred would read.
    version = getattr(verifiable, pinned)
    empty = provider_copy(verifiable.base, tmp_path / "empty", datasets=())
    client = _client(tmp_path, verifiable, router=_router(verifiable, empty))
    with pytest.raises(ResolutionError, match="no other location is tried") as raised:
        client.verify_placements(version, policy="canonical")
    assert raised.value.policy == "canonical"
    assert raised.value.locations[-1] == f"location {P1} (canonical, s3/parquet)"
    assert opened.targets == [P1]
    assert not client.cache.path(EntryKind.PARQUET, verifiable.base.parquet(COUNTS)).exists()
    _shown(raised.value, empty, verifiable.p2)


def test_a_canonical_copy_with_other_bytes_fails_closed(
    tmp_path: Path, verifiable: Verifiable, opened: Opened
) -> None:
    changed = provider_copy(verifiable.base, tmp_path / "changed")
    path = changed / f"parquet/v1/{verifiable.base.parquet(COUNTS)}.parquet"
    path.write_bytes(b"x" * path.stat().st_size)
    client = _client(tmp_path, verifiable, router=_router(verifiable, changed))
    with pytest.raises(VerificationFailed):
        client.verify_placements(verifiable.recorded)
    assert opened.targets == [P1]
    assert not client.cache.path(EntryKind.PARQUET, verifiable.base.parquet(COUNTS)).exists()


def test_a_refused_credential_is_not_replaced_and_its_values_are_never_shown(
    tmp_path: Path, verifiable: Verifiable, monkeypatch: pytest.MonkeyPatch, opened: Opened
) -> None:
    built = record_r2(monkeypatch, verifiable.p1)
    router = Router(
        Targets(
            {
                TARGETS_VARIABLE: f"{P1},{P2}",
                target_variable(P1): "s3:curated-read",
                target_variable(P2): f"local:{verifiable.p2}",
                **PUBLISHER_SETTINGS,
            }
        )
    )
    client = _client(tmp_path, verifiable, router=router, require_least_privilege=True)
    with pytest.raises(PolicyRefused, match="least privilege is required") as raised:
        client.verify_placements(verifiable.recorded)
    for value in PUBLISHER_SETTINGS.values():
        assert value not in f"{raised.value} {raised.value!r}"
    assert built.adapters == [] and opened.targets == [P1]


# Other versions, policies and limits ------------------------------------------------------------


def test_a_version_held_as_another_catalogue_is_refused(
    tmp_path: Path, verifiable: Verifiable, recorded: Recorded
) -> None:
    client = _client(tmp_path, verifiable)
    version = verifiable.base.catalog_sha256
    client.load(COUNTS, version=version)
    reads = list(recorded.reads)
    with pytest.raises(ResolutionError, match="not a placement catalogue") as raised:
        client.verify_placements(version)
    assert raised.value.locations == (client.cache.location(EntryKind.CATALOGUE_V2),)
    assert recorded.reads == reads


def test_a_version_that_is_not_a_placement_catalogue_is_never_substituted(
    tmp_path: Path, verifiable: Verifiable, recorded: Recorded, opened: Opened
) -> None:
    version = verifiable.base.catalog_sha256
    with pytest.raises(ResolutionError):
        _client(tmp_path, verifiable).verify_placements(version)
    assert recorded.reads == [placements.key(version)]
    assert opened.targets == []


def test_local_proves_what_canonical_proves_from_the_same_locations(
    tmp_path: Path, verifiable: Verifiable, opened: Opened, recorded: Recorded
) -> None:
    # local reads exactly as canonical (CANONICAL_READS). Each client has a cache of its own: the
    # same archive objects and canonical artifacts are read, in the same order, and the report
    # and records differ in their policy only.
    results: dict[str, Retrieved[dict[str, object]]] = {}
    seen: dict[str, tuple[list[str], list[str], list[tuple[str, str]]]] = {}
    for policy in ("canonical", "local"):
        reads, targets, artifacts = len(recorded.reads), len(opened.targets), len(opened.artifacts)
        client = _client(tmp_path / policy, verifiable)
        results[policy] = client.verify_placements(verifiable.recorded, policy=policy)
        seen[policy] = (
            recorded.reads[reads:],
            opened.targets[targets:],
            opened.artifacts[artifacts:],
        )
    canonical, local = results["canonical"], results["local"]
    assert local.value == {**canonical.value, "policy": "local"}
    tables = local.value["tables"]
    assert isinstance(tables, list)
    assert [table["status"] for table in tables] == ["verified"] * len(DATASETS)
    assert seen["local"] == seen["canonical"]
    assert seen["local"][1] == [P1, P1]  # the canonical location only, never the serving copy
    described = [
        [
            {key: value for key, value in record.describe().items() if key != "policy"}
            for record in result.records
        ]
        for result in (canonical, local)
    ]
    assert described[0] == described[1]
    assert [record.policy for record in local.records] == [Policy.LOCAL] * len(DATASETS)
    # Mismatches, the cache's limit and budget are as under canonical, before any table is read.
    with pytest.raises(VerificationFailed) as raised:
        _client(tmp_path / "wrong", verifiable).verify_placements(
            verifiable.wrong_first, policy="local"
        )
    assert raised.value.policy == "local"
    sizes = [verifiable.base.size(dataset) for dataset in DATASETS]
    budget = _client(tmp_path / "canonical", verifiable).cache.usage().size_bytes - 1
    for name, config in (
        ("over the cache's", _config(tmp_path / "limited", max_artifact_bytes=min(sizes) - 1)),
        ("budget", _config(tmp_path / "tight", max_total_bytes=budget)),
    ):
        opened.artifacts.clear()
        with pytest.raises(PolicyRefused, match=name) as refused:
            _client(tmp_path, verifiable, config=config).verify_placements(
                verifiable.recorded, policy="local"
            )
        assert refused.value.policy == "local" and opened.artifacts == []


@pytest.mark.parametrize(
    "policy",
    [policy for policy in Policy if policy not in (Policy.OFFLINE, Policy.CANONICAL, Policy.LOCAL)],
)
def test_every_other_policy_is_refused_before_anything_is_read(
    tmp_path: Path, verifiable: Verifiable, recorded: Recorded, opened: Opened, policy: Policy
) -> None:
    client = _client(tmp_path, verifiable)
    with pytest.raises(PolicyNotSupported, match="refused rather than replaced") as raised:
        client.verify_placements(verifiable.recorded, policy=policy)
    assert raised.value.policy == policy.value
    with pytest.raises(PolicyNotSupported):
        _client(tmp_path / "other", verifiable).verify_placements(
            verifiable.recorded, policy=policy.value
        )
    assert recorded.reads == [] and opened.targets == []


@pytest.mark.parametrize("version", ["latest", "A" * 64, "a" * 63, 7])
def test_a_version_is_a_full_sha256(
    tmp_path: Path, verifiable: Verifiable, recorded: Recorded, version: object
) -> None:
    with pytest.raises(ResolutionError, match="full lowercase SHA-256"):
        _client(tmp_path, verifiable).verify_placements(version)  # type: ignore[arg-type]
    assert recorded.reads == []


def test_the_limit_and_budget_are_checked_before_any_table_is_read(
    tmp_path: Path, verifiable: Verifiable, opened: Opened
) -> None:
    sizes = [verifiable.base.size(dataset) for dataset in DATASETS]
    limited = _config(tmp_path / "limited", max_artifact_bytes=min(sizes) - 1)
    with pytest.raises(PolicyRefused, match="over the cache's"):
        _client(tmp_path, verifiable, config=limited).verify_placements(verifiable.recorded)
    assert opened.artifacts == []
    # A budget that holds the catalogues and one table, but not both tables.
    measured = _client(tmp_path / "measured", verifiable)
    measured.verify_placements(verifiable.recorded)
    budget = measured.cache.usage().size_bytes - 1
    opened.artifacts.clear()
    tight = _config(tmp_path / "tight", max_total_bytes=budget)
    with pytest.raises(PolicyRefused, match="budget"):
        _client(tmp_path, verifiable, config=tight).verify_placements(verifiable.recorded)
    assert opened.artifacts == []


def test_a_parquet_that_is_not_its_declared_table_fails_verification(
    tmp_path: Path, verifiable: Verifiable, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unreadable(*args: object, **kwargs: object) -> str:
        raise content.ContentError("it is not the declared table (example reason).")

    monkeypatch.setattr(content, "content_sha256_of_parquet", unreadable)
    with pytest.raises(VerificationFailed, match="example reason") as raised:
        _client(tmp_path, verifiable).verify_placements(verifiable.recorded)
    assert isinstance(raised.value.__cause__, content.ContentError)
