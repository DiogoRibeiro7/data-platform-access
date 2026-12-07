"""Scenario I: quota exhaustion refuses remote reads; the cache and offline keep working.

A deployment registers two example providers, P1 and P2, with connectors' provider registry,
each with one example quota, and supplies measurements of it. The router assesses them with
connectors' ``assess`` and data-platform-core's threshold policy (ADR 0006): at or above 95% a
non-essential read is refused, at or above 85% a large one is, and a large read needs a quota
measured below 85%: unknown usage (no measurement, an unknown value, a provider that is not
registered) is unknown, never zero, and a lower bound does not establish capacity either.

A refusal is :class:`~data_platform_access.errors.QuotaRefused`, naming the policy, the provider
and the reason, and nothing is built or read. Reads from the cache, under ``canonical`` or
``offline``, consult no quota. Nothing raises a quota, changes a plan or activates a provider:
the registry is the same after every call. Every test runs inside the network guard.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from data_platform_connectors.providers.registry import install_providers, registry
from data_platform_core.config.providers import Basis, Measurement, ProviderStatus
from support.curated_archive import COUNTS, Published, build_archive
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    P1,
    P2,
    P3,
    Opened,
    example_provider,
    isolated_providers,
    measurement,
    placed,
    provider_copy,
    publish_placements,
    record_locations,
    target_settings,
)

from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import PolicyRefused, QuotaRefused, ResolutionError
from data_platform_access.router import Router
from data_platform_access.targets import Targets

P4 = "example-d"
"""An example provider registered as inactive."""
LARGE = 1
"""A large-read threshold every table reaches: each read is large."""
SMALL = 1 << 30
"""A large-read threshold no table reaches: each read is small."""


@dataclass(frozen=True)
class Quotas:
    base: Published
    both: str
    """P1 canonical, P2 serving."""
    unregistered: str
    """P3 canonical: a provider that is not registered."""
    inactive: str
    """P4 canonical: a provider registered as inactive."""
    p1: Path
    p2: Path
    p3: Path
    p4: Path


@pytest.fixture(scope="module")
def quotas(tmp_path_factory: pytest.TempPathFactory) -> Quotas:
    root = tmp_path_factory.mktemp("quotas")
    base = build_archive(root / "work", root / "archive")
    p1 = provider_copy(base, root / "providers" / P1)
    p2 = provider_copy(base, root / "providers" / P2)
    p3 = provider_copy(base, root / "providers" / P3)
    p4 = provider_copy(base, root / "providers" / P4)
    both = publish_placements(base, placed(base, (P1, "canonical"), (P2, "serving")))
    unregistered = publish_placements(base, placed(base, (P3, "canonical")))
    inactive = publish_placements(base, placed(base, (P4, "canonical")))
    return Quotas(base, both, unregistered, inactive, p1, p2, p3, p4)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture(autouse=True)
def _providers(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """P1 and P2 registered, and P4 inactive, in a registry of the test's own.

    Every call leaves it as it was: no quota raised, no plan changed, nothing activated.
    """
    isolated_providers(monkeypatch)
    inactive = example_provider(P4, status=ProviderStatus.INACTIVE)
    install_providers({P1: example_provider(P1), P2: example_provider(P2), P4: inactive})
    before = dict(registry())
    yield
    assert dict(registry()) == before and P3 not in registry()
    assert registry()[P4].status is ProviderStatus.INACTIVE


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> Opened:
    return record_locations(monkeypatch)


def _client(
    root: Path,
    quotas: Quotas,
    measurements: Sequence[Measurement],
    *,
    large_read_bytes: int = SMALL,
) -> DataClient:
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(quotas.base.archive),
        router=Router(
            Targets(target_settings({P1: quotas.p1, P2: quotas.p2, P3: quotas.p3, P4: quotas.p4})),
            measurements=measurements,
            large_read_bytes=large_read_bytes,
        ),
    )


def _refused(error: QuotaRefused, policy: str, *providers: str) -> None:
    assert error.policy == policy and f"policy: {policy}" in str(error)
    for provider in providers:
        assert any(item.startswith(f"location {provider} ") for item in error.locations)
    assert "no quota or provider was changed" in str(error)


# At or above 95%: every non-essential read is refused --------------------------------------------


@pytest.mark.parametrize("used", [950.0, 999.0, 1000.0, 1200.0])
def test_at_or_above_95_percent_even_a_small_read_is_refused(
    tmp_path: Path, quotas: Quotas, opened: Opened, used: float
) -> None:
    client = _client(tmp_path, quotas, [measurement(P1, used), measurement(P2, 10.0)])
    with pytest.raises(QuotaRefused, match="at or above 95%") as raised:
        client.load(COUNTS, version=quotas.both)
    _refused(raised.value, "canonical", P1)
    assert f"quota class-b-operations is at {used / 1000:.0%}" in str(raised.value)
    assert isinstance(raised.value, PolicyRefused)
    assert opened.targets == [] and opened.artifacts == []
    assert not client.cache.path(EntryKind.PARQUET, quotas.base.parquet(COUNTS)).exists()


def test_just_below_95_percent_a_small_read_proceeds(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    client = _client(tmp_path, quotas, [measurement(P1, 949.0)])
    (record,) = client.load(COUNTS, version=quotas.both).records
    assert record.provider_id == P1 and opened.targets == [P1]


# At or above 85%: a large read is refused ---------------------------------------------------------


@pytest.mark.parametrize("used", [850.0, 900.0, 949.0])
def test_at_or_above_85_percent_a_large_read_is_refused_and_a_small_one_is_not(
    tmp_path: Path, quotas: Quotas, opened: Opened, used: float
) -> None:
    large = _client(tmp_path / "large", quotas, [measurement(P1, used)], large_read_bytes=LARGE)
    with pytest.raises(QuotaRefused, match="at or above 85%, so a large read is refused") as raised:
        large.load(COUNTS, version=quotas.both)
    _refused(raised.value, "canonical", P1)
    assert opened.targets == []
    small = _client(tmp_path / "small", quotas, [measurement(P1, used)])
    (record,) = small.load(COUNTS, version=quotas.both).records
    assert record.provider_id == P1 and opened.targets == [P1]


def test_a_large_read_proceeds_when_the_quota_is_measured_below_85_percent(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    client = _client(tmp_path, quotas, [measurement(P1, 849.0)], large_read_bytes=LARGE)
    (record,) = client.load(COUNTS, version=quotas.both).records
    assert (record.provider_id, record.transport) == (P1, "archive")


# Unknown usage is not zero ------------------------------------------------------------------------


@pytest.mark.parametrize(
    "measurements",
    [[], [measurement(P1, None)]],
    ids=["no measurement", "unknown value"],
)
def test_unknown_usage_refuses_a_large_read_and_lets_a_small_one_proceed(
    tmp_path: Path, quotas: Quotas, opened: Opened, measurements: list[Measurement]
) -> None:
    large = _client(tmp_path / "large", quotas, measurements, large_read_bytes=LARGE)
    with pytest.raises(QuotaRefused, match="unknown, which is not zero") as raised:
        large.load(COUNTS, version=quotas.both)
    _refused(raised.value, "canonical", P1)
    assert opened.targets == []
    small = _client(tmp_path / "small", quotas, measurements)
    assert small.load(COUNTS, version=quotas.both).records[0].provider_id == P1


@pytest.mark.parametrize("basis", [Basis.LOWER_BOUND, Basis.ESTIMATED])
def test_a_figure_that_is_not_measured_does_not_establish_capacity(
    tmp_path: Path, quotas: Quotas, opened: Opened, basis: Basis
) -> None:
    client = _client(tmp_path, quotas, [measurement(P1, 10.0, basis=basis)], large_read_bytes=LARGE)
    with pytest.raises(QuotaRefused, match="does not establish capacity") as raised:
        client.load(COUNTS, version=quotas.both)
    assert f"by a {basis.value} figure" in str(raised.value)
    assert opened.targets == []


def test_a_provider_that_is_not_registered_has_unknown_usage(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    large = _client(tmp_path / "large", quotas, [], large_read_bytes=LARGE)
    with pytest.raises(QuotaRefused, match="not registered") as raised:
        large.load(COUNTS, version=quotas.unregistered)
    _refused(raised.value, "canonical", P3)
    assert "unknown, which is not zero" in str(raised.value)
    small = _client(tmp_path / "small", quotas, [])
    assert small.load(COUNTS, version=quotas.unregistered).records[0].provider_id == P3
    assert opened.targets == [P3]


# Preferred and remote -----------------------------------------------------------------------------


def test_preferred_reads_the_provider_with_quota_headroom(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    client = _client(tmp_path, quotas, [measurement(P1, 960.0), measurement(P2, 100.0)])
    (record,) = client.load(COUNTS, version=quotas.both, policy="preferred").records
    assert (record.provider_id, record.role) == (P2, "serving")
    assert opened.targets == [P2]


def test_preferred_orders_by_quota_headroom_when_both_may_be_read(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    # P1 is at 90% (a small read may proceed), P2 at 10%: P2 first.
    client = _client(tmp_path, quotas, [measurement(P1, 900.0), measurement(P2, 100.0)])
    (record,) = client.load(COUNTS, version=quotas.both, policy="preferred").records
    assert record.provider_id == P2 and opened.targets == [P2]


def test_preferred_with_every_provider_exhausted_is_refused(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    client = _client(tmp_path, quotas, [measurement(P1, 990.0), measurement(P2, 950.0)])
    with pytest.raises(QuotaRefused) as raised:
        client.load(COUNTS, version=quotas.both, policy="preferred")
    _refused(raised.value, "preferred", P1, P2)
    assert opened.targets == []


def test_remote_names_one_provider_and_its_quota_refuses_it(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    client = _client(tmp_path, quotas, [measurement(P1, 0.0), measurement(P2, 970.0)])
    with pytest.raises(QuotaRefused) as raised:
        client.load(COUNTS, version=quotas.both, policy="remote", provider=P2)
    _refused(raised.value, "remote", P2)
    assert not any(item.startswith(f"location {P1} ") for item in raised.value.locations)
    assert opened.targets == []


# The cache and offline keep working; nothing is activated ----------------------------------------


def test_cached_tables_are_served_under_exhaustion_without_consulting_the_quota(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    root = tmp_path / "shared"
    first = _client(root, quotas, [measurement(P1, 100.0)]).load(COUNTS, version=quotas.both)
    assessed: list[int] = []

    def exhausted() -> list[Measurement]:
        assessed.append(1)
        return [measurement(P1, 1000.0), measurement(P2, 1000.0)]

    client = DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(quotas.base.archive),
        router=Router(Targets(target_settings({P1: quotas.p1})), measurements=exhausted),
    )
    for policy in ("canonical", "offline", "preferred"):
        result = client.load(COUNTS, version=quotas.both, policy=policy)
        (record,) = result.records
        assert (record.transport, record.from_cache) == ("cache", True)
        assert result.value.equals(first.value)
    assert client.load(COUNTS, version=quotas.base.catalog_sha256, policy="offline").records
    assert assessed == [] and opened.targets == [P1]


def test_an_inactive_provider_is_refused_and_never_activated(
    tmp_path: Path, quotas: Quotas, opened: Opened
) -> None:
    client = _client(tmp_path, quotas, [measurement(P4, 0.0)])
    with pytest.raises(ResolutionError, match="inactive in the provider registry") as raised:
        client.load(COUNTS, version=quotas.inactive)
    assert not isinstance(raised.value, QuotaRefused)
    assert "a read never activates one" in str(raised.value)
    assert opened.targets == []
