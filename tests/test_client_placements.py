"""The client and placement catalogues: recognition, the router's reads, and v1/v2 left alone."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from support.curated_archive import (
    COUNTS,
    OBSERVATIONS,
    PUBLISHER_SETTINGS,
    READ_SETTINGS,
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
    placed,
    provider_copy,
    publish_placements,
    record_locations,
    target_settings,
)

from data_platform_access import placements
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import (
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.router import Router
from data_platform_access.targets import TARGETS_VARIABLE, Targets, target_variable


@dataclass(frozen=True)
class Placed:
    base: Published
    version: str
    """P1 canonical, P2 serving."""
    p1: Path
    p2: Path


@pytest.fixture(scope="module")
def placed_archive(tmp_path_factory: pytest.TempPathFactory) -> Placed:
    root = tmp_path_factory.mktemp("client-placements")
    base = build_archive(root / "work", root / "archive")
    p1 = provider_copy(base, root / "providers" / P1)
    p2 = provider_copy(base, root / "providers" / P2)
    version = publish_placements(base, placed(base, (P1, "canonical"), (P2, "serving")))
    return Placed(base, version, p1, p2)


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


def _config(root: Path) -> CacheConfig:
    return CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated")


def _client(
    root: Path,
    placed_archive: Placed,
    *,
    router: Router | None = None,
    archive: bool = True,
    **kwargs: object,
) -> DataClient:
    location = ArchiveLocation.local(placed_archive.base.archive) if archive else None
    return DataClient(cache=_config(root), archive=location, router=router, **kwargs)  # type: ignore[arg-type]


def _router(placed_archive: Placed) -> Router:
    return Router(Targets(target_settings({P1: placed_archive.p1, P2: placed_archive.p2})))


def _base_keys(base: Published) -> list[str]:
    return [f"catalog/v2/{base.catalog_sha256}.json", f"parquet/v1/{base.parquet(COUNTS)}.parquet"]


# The v1 and v2 paths --------------------------------------------------------------------------


def test_a_v2_version_reads_as_before_through_one_archive_store(
    tmp_path: Path, placed_archive: Placed, recorded: Recorded, opened: Opened
) -> None:
    base = placed_archive.base
    plain = _client(tmp_path / "plain", placed_archive).load(COUNTS, version=base.catalog_sha256)
    assert recorded.reads == _base_keys(base) and len(recorded.stores) == 1
    routed = _client(tmp_path / "routed", placed_archive, router=_router(placed_archive))
    result = routed.load(COUNTS, version=base.catalog_sha256)
    # One read of catalog/v4/<version>.json finds no placement catalogue; the same store reads on.
    assert recorded.reads[2:] == [placements.key(base.catalog_sha256), *_base_keys(base)]
    assert len(recorded.stores) == 2
    assert result.records == plain.records and result.value.equals(plain.value)
    assert opened.targets == []
    # A version the cache holds as a v2 catalogue is not looked for again.
    routed.load(OBSERVATIONS, version=base.catalog_sha256)
    assert placements.key(base.catalog_sha256) not in recorded.reads[5:]


def test_arguments_are_checked_before_the_archive_is_asked(
    tmp_path: Path, placed_archive: Placed, recorded: Recorded
) -> None:
    client = _client(tmp_path, placed_archive, router=_router(placed_archive))
    version = placed_archive.base.catalog_sha256
    with pytest.raises(TypeError):
        client.load(COUNTS, version=version, columns="region")
    with pytest.raises(ValueError, match="takes no columns"):
        client.load(COUNTS, version=placed_archive.version, columns=["region"], output="path")
    with pytest.raises(ValueError, match="only under the remote policy"):
        client.stream(COUNTS, version=version, provider=P1)
    assert recorded.reads == [] and recorded.stores == []


@pytest.mark.parametrize("policy", ["preferred", "remote"])
def test_preferred_and_remote_stay_unsupported_for_v2_versions(
    tmp_path: Path, placed_archive: Placed, policy: str
) -> None:
    version = placed_archive.base.catalog_sha256
    for client in (
        _client(tmp_path / "plain", placed_archive),
        _client(tmp_path / "routed", placed_archive, router=_router(placed_archive)),
    ):
        provider = P1 if policy == "remote" else None
        with pytest.raises(PolicyNotSupported, match="refused rather than replaced"):
            client.load(COUNTS, version=version, policy=policy, provider=provider)


def test_a_provider_is_named_only_under_remote_for_a_placement_catalogue(
    tmp_path: Path, placed_archive: Placed
) -> None:
    client = _client(tmp_path, placed_archive, router=_router(placed_archive))
    with pytest.raises(ValueError, match="only under the remote policy"):
        client.load(COUNTS, version=placed_archive.base.catalog_sha256, provider=P1)
    with pytest.raises(ValueError, match="only under the remote policy"):
        client.load(COUNTS, version=placed_archive.version, provider=P1)
    with pytest.raises(ValueError, match="give its provider ID"):
        client.stream(COUNTS, version=placed_archive.version, policy="remote")
    with pytest.raises(ValueError, match="logical name"):
        client.load(
            COUNTS, version=placed_archive.version, policy="remote", provider="example.invalid"
        )


def test_describe_refuses_a_placement_catalogue(tmp_path: Path, placed_archive: Placed) -> None:
    client = _client(tmp_path, placed_archive, router=_router(placed_archive))
    client.load(COUNTS, version=placed_archive.version)
    with pytest.raises(ResolutionError, match="placement \\(version 4\\) catalogue"):
        client.describe(COUNTS, version=placed_archive.version)


# Reading a placement catalogue's table --------------------------------------------------------


def test_the_metadata_names_the_location_and_never_its_target(
    tmp_path: Path, placed_archive: Placed
) -> None:
    client = _client(tmp_path, placed_archive, router=_router(placed_archive))
    remote = client.load(COUNTS, version=placed_archive.version, policy="remote", provider=P2)
    (record,) = remote.records
    assert (record.provider_id, record.role, record.transport) == (P2, "serving", "archive")
    assert (record.policy, record.least_privilege, record.schema_version) == ("remote", None, 1)
    described = repr(record.describe())
    for path in (placed_archive.p1, placed_archive.p2):
        assert str(path) not in described and str(path.parent) not in described
    hit = client.load(COUNTS, version=placed_archive.version, policy="remote", provider=P2)
    assert (hit.records[0].provider_id, hit.records[0].transport) == ("local", "cache")


def test_a_client_without_a_router_reads_placement_catalogues_from_the_cache_only(
    tmp_path: Path, placed_archive: Placed, opened: Opened
) -> None:
    root = tmp_path / "shared"
    _client(root, placed_archive, router=_router(placed_archive)).load(
        COUNTS, version=placed_archive.version
    )
    plain = _client(root, placed_archive)
    for policy in ("canonical", "offline", "preferred"):
        (record,) = plain.load(COUNTS, version=placed_archive.version, policy=policy).records
        assert record.transport == "cache"
    with pytest.raises(ResolutionError, match="no router"):
        plain.load(OBSERVATIONS, version=placed_archive.version)
    with pytest.raises(NotInCache):
        plain.load(OBSERVATIONS, version=placed_archive.version, policy="offline")
    assert opened.targets == [P1]


def test_offline_reads_the_cache_only_and_builds_no_target(
    tmp_path: Path, placed_archive: Placed, opened: Opened, recorded: Recorded
) -> None:
    client = _client(tmp_path, placed_archive, router=_router(placed_archive))
    client.load(COUNTS, version=placed_archive.version)
    reads = list(recorded.reads)
    with pytest.raises(NotInCache, match="offline policy reads nothing else") as raised:
        client.load(OBSERVATIONS, version=placed_archive.version, policy="offline")
    assert raised.value.policy == "offline"
    assert recorded.reads == reads and opened.targets == [P1]
    # A version the cache does not hold as a placement catalogue is not looked for offline.
    fresh = _client(tmp_path / "fresh", placed_archive, router=_router(placed_archive))
    with pytest.raises(NotInCache):
        fresh.load(COUNTS, version=placed_archive.version, policy="offline")
    assert recorded.reads == reads and len(recorded.stores) == 1


def test_unknown_columns_are_refused_before_any_location_is_read(
    tmp_path: Path, placed_archive: Placed, opened: Opened
) -> None:
    client = _client(tmp_path, placed_archive, router=_router(placed_archive))
    with pytest.raises(ResolutionError, match="has no column"):
        client.load(COUNTS, version=placed_archive.version, columns=["missing"])
    with pytest.raises(ResolutionError, match=r"holds no table example\.missing"):
        client.load("example.missing", version=placed_archive.version)
    assert opened.targets == []


def test_a_cached_table_that_changed_fails_closed(
    tmp_path: Path, placed_archive: Placed, opened: Opened
) -> None:
    client = _client(tmp_path, placed_archive, router=_router(placed_archive))
    client.load(COUNTS, version=placed_archive.version)
    path = client.cache.path(EntryKind.PARQUET, placed_archive.base.parquet(COUNTS))
    path.chmod(0o644)
    path.write_bytes(b"x" * path.stat().st_size)
    with pytest.raises(VerificationFailed):
        client.load(COUNTS, version=placed_archive.version, policy="preferred")
    assert opened.targets == [P1]


def test_a_placement_catalogue_that_does_not_verify_is_refused(
    tmp_path: Path, placed_archive: Placed
) -> None:
    base = placed_archive.base
    payload = (base.archive / placements.key(placed_archive.version)).read_bytes()
    forged = "f" * 64
    path = base.archive / placements.key(forged)
    path.write_bytes(payload)
    try:
        client = _client(tmp_path, placed_archive, router=_router(placed_archive))
        with pytest.raises(VerificationFailed):
            client.load(COUNTS, version=forged)
    finally:
        path.unlink()
    assert not client.cache.path(EntryKind.CATALOGUE_V4, forged).exists()


def test_a_placement_catalogue_whose_base_is_missing_is_an_error(
    tmp_path: Path, placed_archive: Placed
) -> None:
    other = build_archive(tmp_path / "work", tmp_path / "other", variant=1)
    version = publish_placements(other, placed(other, (P1, "canonical")))
    payload = (other.archive / placements.key(version)).read_bytes()
    target = placed_archive.base.archive / placements.key(version)
    target.write_bytes(payload)
    try:
        client = _client(tmp_path / "client", placed_archive, router=_router(placed_archive))
        with pytest.raises(ResolutionError) as raised:
            client.load(COUNTS, version=version)
    finally:
        target.unlink()
    assert isinstance(raised.value.__cause__, FileNotFoundError)


# Least privilege ------------------------------------------------------------------------------


def _s3_router(placed_archive: Placed, settings: dict[str, str]) -> Router:
    return Router(
        Targets(
            {
                TARGETS_VARIABLE: f"{P1},{P2}",
                target_variable(P1): "s3:curated-read",
                target_variable(P2): f"local:{placed_archive.p2}",
                **settings,
            }
        )
    )


def test_an_s3_location_reports_least_privilege(
    tmp_path: Path, placed_archive: Placed, monkeypatch: pytest.MonkeyPatch
) -> None:
    built = record_r2(monkeypatch, placed_archive.p1)
    client = _client(tmp_path, placed_archive, router=_s3_router(placed_archive, READ_SETTINGS))
    (record,) = client.load(COUNTS, version=placed_archive.version).records
    assert (record.provider_id, record.least_privilege) == (P1, True)
    assert len(built.gets) == 1
    for value in READ_SETTINGS.values():
        assert value not in repr(record.describe())


@pytest.mark.parametrize("policy", ["canonical", "preferred"])
def test_a_broader_credential_is_refused_and_nothing_else_is_tried(
    tmp_path: Path,
    placed_archive: Placed,
    monkeypatch: pytest.MonkeyPatch,
    opened: Opened,
    policy: str,
) -> None:
    built = record_r2(monkeypatch, placed_archive.p1)
    client = _client(
        tmp_path,
        placed_archive,
        router=_s3_router(placed_archive, PUBLISHER_SETTINGS),
        require_least_privilege=True,
    )
    with pytest.raises(PolicyRefused, match="least privilege is required") as raised:
        client.load(COUNTS, version=placed_archive.version, policy=policy)
    error = raised.value
    assert error.policy == policy and f"location {P1} (canonical, s3/parquet)" in error.locations
    for value in PUBLISHER_SETTINGS.values():
        assert value not in str(error)
    assert built.adapters == [] and opened.targets == [P1]


# Configuration --------------------------------------------------------------------------------


def test_from_env_gives_a_router_when_targets_are_listed(
    tmp_path: Path, placed_archive: Placed
) -> None:
    environ = {"DATA_PLATFORM_CACHE_DIR": str(tmp_path)}
    assert DataClient.from_env(environ).router is None
    settings = {**environ, **target_settings({P1: placed_archive.p1})}
    settings |= {
        "DATA_PLATFORM_ARCHIVE": "local",
        "DATA_PLATFORM_ARCHIVE_ROOT": str(placed_archive.base.archive),
    }
    client = DataClient.from_env(settings)
    assert client.router is not None and client.router.targets.providers() == (P1,)
    (record,) = client.load(COUNTS, version=placed_archive.version).records
    assert record.provider_id == P1
    with pytest.raises(TypeError):
        DataClient(cache=_config(tmp_path), router="router")  # type: ignore[arg-type]


def test_the_default_policy_stays_offline_or_canonical(tmp_path: Path) -> None:
    calls: list[Callable[[], object]] = [
        lambda: DataClient(cache=_config(tmp_path), policy="preferred"),
        lambda: DataClient(cache=_config(tmp_path), policy="remote", router=Router()),
    ]
    for call in calls:
        with pytest.raises(PolicyNotSupported):
            call()
