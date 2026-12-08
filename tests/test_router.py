"""The router: every branch of every policy, and the health, quota, registry and reader gates."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from data_platform_connectors.providers.registry import install_providers
from data_platform_core.config.providers import Evidence, Measurement, ProviderStatus
from data_platform_lakehouse.archive.catalogue import TableEntry, parse_manifest
from support.curated_archive import COUNTS, build_archive
from support.network_guard import network_guard
from support.placed_archive import (
    P1,
    P2,
    P3,
    example_provider,
    isolated_providers,
    location,
    measurement,
)

from data_platform_access.errors import (
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    QuotaRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.placements import Location, Placement, PlacementError
from data_platform_access.policy import Policy
from data_platform_access.result import Role
from data_platform_access.router import LARGE_READ_BYTES, Health, Request, Route, Router
from data_platform_access.targets import Targets

IDENTITY = "d" * 64
CACHE = "cache /example/curated"


@pytest.fixture(scope="module")
def entry(tmp_path_factory: pytest.TempPathFactory) -> TableEntry:
    root = tmp_path_factory.mktemp("router")
    published = build_archive(root / "work", root / "archive")
    raw = (root / "archive" / f"catalog/v2/{published.catalog_sha256}.json").read_bytes()
    (found,) = (
        item
        for item in parse_manifest(raw, published.catalog_sha256)
        if item.definition.dataset_id == COUNTS
    )
    return found


@pytest.fixture(autouse=True)
def _registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A provider registry of the test's own, and the network guard allowing nothing."""
    isolated_providers(monkeypatch)
    with network_guard() as guard:
        yield
    assert guard.blocked == []


def _placement(entry: TableEntry, *located: tuple[str, Role] | Location) -> Placement:
    locations = tuple(
        item
        if isinstance(item, Location)
        else location(item[0], entry.parquet_sha256, role=item[1])
        for item in located
    )
    return Placement(IDENTITY, entry, locations)


def _request(
    policy: Policy | str = "canonical",
    *,
    cached: bool = False,
    size: int = 10,
    provider: str | None = None,
    essential: bool = False,
) -> Request:
    return Request(
        dataset_id=COUNTS,
        catalog_sha256=IDENTITY,
        policy=policy,  # type: ignore[arg-type]
        size_bytes=size,
        cached=cached,
        provider_id=provider,
        essential=essential,
    )


def _never(*args: object) -> Health:
    raise AssertionError("consulted")


def _no_measurements() -> list[Measurement]:
    raise AssertionError("assessed")


def _order(route: Route) -> list[str]:
    return [item.provider_id for item in route.candidates]


# Requests and routers -------------------------------------------------------------------------


def test_a_request_pins_a_full_identity_and_a_routed_policy() -> None:
    assert _request().policy is Policy.CANONICAL
    assert _request("remote", provider=P1).provider_id == P1
    for bad in ("latest", "D" * 64, "d" * 63, ""):
        with pytest.raises(ValueError, match="full lowercase SHA-256"):
            Request(
                dataset_id=COUNTS,
                catalog_sha256=bad,
                policy=Policy.CANONICAL,
                size_bytes=1,
                cached=False,
            )
    assert _request("local").policy is Policy.LOCAL
    with pytest.raises(PolicyNotSupported, match="refused rather than replaced"):
        _request("hybrid")
    with pytest.raises(ValueError, match="names"):
        _request("remote")
    with pytest.raises(ValueError, match="remote policy only"):
        _request("preferred", provider=P1)
    with pytest.raises(PlacementError):
        _request("remote", provider="https://example.invalid")
    with pytest.raises(ValueError):
        _request(size=-1)
    with pytest.raises(TypeError):
        Request(
            dataset_id=COUNTS,
            catalog_sha256=IDENTITY,
            policy=Policy.OFFLINE,
            size_bytes=1,
            cached=1,  # type: ignore[arg-type]
        )
    with pytest.raises(ValueError):
        Request(
            dataset_id="",
            catalog_sha256=IDENTITY,
            policy=Policy.OFFLINE,
            size_bytes=1,
            cached=False,
        )


def test_a_router_checks_its_inputs_and_builds_nothing() -> None:
    router = Router()
    assert router.large_read_bytes == LARGE_READ_BYTES and isinstance(router.targets, Targets)
    with pytest.raises(TypeError):
        Router("targets")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        Router(health="healthy")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        Router(measurements="none")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        Router(large_read_bytes=0)


def test_health_defaults_to_unknown_and_unknown_is_not_healthy() -> None:
    assert Router().health(P1) is Health.UNKNOWN
    mapping = Router(health={P1: "healthy", P2: Health.DEGRADED})
    assert (mapping.health(P1), mapping.health(P2), mapping.health(P3)) == (
        Health.HEALTHY,
        Health.DEGRADED,
        Health.UNKNOWN,
    )
    assert Router(health=lambda provider: "unavailable").health(P1) is Health.UNAVAILABLE
    with pytest.raises(ValueError, match="one of healthy"):
        Router(health={P1: "up"}).health(P1)


def test_a_route_is_for_the_requested_table_at_the_pinned_version(entry: TableEntry) -> None:
    router = Router()
    placement = Placement("e" * 64, entry, (location(P1, entry.parquet_sha256),))
    with pytest.raises(ValueError, match="pinned version"):
        router.route(_request(), placement, cache_location=CACHE)
    with pytest.raises(TypeError):
        router.route("request", placement, cache_location=CACHE)  # type: ignore[arg-type]


# The cache and offline ------------------------------------------------------------------------


@pytest.mark.parametrize("policy", ["offline", "canonical", "preferred"])
def test_a_cache_hit_consults_nothing(entry: TableEntry, policy: str) -> None:
    router = Router(Targets({}), health=_never, measurements=_no_measurements)
    route = router.route(
        _request(policy, cached=True), _placement(entry, (P1, "canonical")), cache_location=CACHE
    )
    assert route.from_cache and route.candidates == () and route.considered == ()
    with pytest.raises(ValueError, match="reads a location"):
        router.read(route, lambda item: item, cache_location=CACHE)


def test_offline_with_a_miss_is_not_in_cache_and_consults_nothing(entry: TableEntry) -> None:
    router = Router(Targets({}), health=_never, measurements=_no_measurements)
    with pytest.raises(NotInCache, match="offline policy reads nothing else") as raised:
        router.route(
            _request("offline"), _placement(entry, (P1, "canonical")), cache_location=CACHE
        )
    assert raised.value.policy == "offline" and raised.value.locations == (CACHE,)


# Canonical ------------------------------------------------------------------------------------


def test_canonical_allows_only_the_canonical_location(entry: TableEntry) -> None:
    router = Router(health={P1: Health.DEGRADED, P2: Health.HEALTHY})
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"))
    route = router.route(_request(), placement, cache_location=CACHE)
    assert _order(route) == [P1] and [item.location.provider_id for item in route.considered] == [
        P1
    ]
    assert not route.moves_on


def test_canonical_refused_by_health_names_the_policy_and_the_location(entry: TableEntry) -> None:
    router = Router(health={P1: Health.UNAVAILABLE, P2: Health.HEALTHY})
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"))
    with pytest.raises(ResolutionError, match="reported unavailable") as raised:
        router.route(_request(), placement, cache_location=CACHE)
    error = raised.value
    assert not isinstance(error, QuotaRefused)
    assert error.policy == "canonical"
    assert error.locations == (CACHE, f"location {P1} (canonical, s3/parquet)")
    assert "canonical location only under canonical" in str(error)


def test_canonical_refused_by_quota_is_quota_refused(entry: TableEntry) -> None:
    install_providers({P1: example_provider(P1)})
    router = Router(measurements=[measurement(P1, 999.0)])
    with pytest.raises(QuotaRefused, match="at or above 95%") as raised:
        router.route(_request(), _placement(entry, (P1, "canonical")), cache_location=CACHE)
    assert isinstance(raised.value, PolicyRefused) and raised.value.policy == "canonical"
    # An essential read passes a quota at 95%.
    route = router.route(
        _request(essential=True), _placement(entry, (P1, "canonical")), cache_location=CACHE
    )
    assert _order(route) == [P1]


# Remote ---------------------------------------------------------------------------------------


def test_remote_allows_only_the_named_location(entry: TableEntry) -> None:
    router = Router(health={P1: Health.HEALTHY})
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"))
    route = router.route(_request("remote", provider=P2), placement, cache_location=CACHE)
    assert _order(route) == [P2] and not route.moves_on
    with pytest.raises(ResolutionError, match=f"no location of .* at provider {P3}") as raised:
        router.route(_request("remote", provider=P3), placement, cache_location=CACHE)
    assert raised.value.policy == "remote"
    unavailable = Router(health={P2: Health.UNAVAILABLE})
    with pytest.raises(ResolutionError, match="named location only under remote"):
        unavailable.route(_request("remote", provider=P2), placement, cache_location=CACHE)


# Preferred ------------------------------------------------------------------------------------


def test_preferred_orders_healthy_then_degraded_then_unknown(entry: TableEntry) -> None:
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"), (P3, "serving"))
    router = Router(health={P3: Health.HEALTHY, P2: Health.DEGRADED})
    route = router.route(_request("preferred"), placement, cache_location=CACHE)
    assert _order(route) == [P3, P2, P1] and route.moves_on
    # Unknown is not healthy: the healthy location comes first, whatever the catalogue order.
    route = Router(health={P2: "healthy"}).route(
        _request("preferred"), placement, cache_location=CACHE
    )
    assert _order(route) == [P2, P1, P3]
    # With nothing known, the catalogue's order: the canonical location, then by provider.
    assert _order(Router().route(_request("preferred"), placement, cache_location=CACHE)) == [
        P1,
        P2,
        P3,
    ]


def test_preferred_leaves_out_an_unavailable_location(entry: TableEntry) -> None:
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"))
    router = Router(health={P1: Health.UNAVAILABLE})
    route = router.route(_request("preferred"), placement, cache_location=CACHE)
    assert _order(route) == [P2]
    assert [(item.location.provider_id, item.refused_by) for item in route.considered] == [
        (P1, "health"),
        (P2, None),
    ]


def test_preferred_orders_by_quota_headroom_after_health(entry: TableEntry) -> None:
    install_providers({P1: example_provider(P1), P2: example_provider(P2)})
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"))
    router = Router(measurements=[measurement(P1, 900.0), measurement(P2, 100.0)])
    assert _order(router.route(_request("preferred"), placement, cache_location=CACHE)) == [P2, P1]
    healthier = Router(
        health={P1: Health.HEALTHY},
        measurements=[measurement(P1, 900.0), measurement(P2, 100.0)],
    )
    assert _order(healthier.route(_request("preferred"), placement, cache_location=CACHE)) == [
        P1,
        P2,
    ]


def test_preferred_with_every_location_refused(entry: TableEntry) -> None:
    install_providers({P1: example_provider(P1), P2: example_provider(P2)})
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"))
    exhausted = Router(measurements=[measurement(P1, 960.0), measurement(P2, 990.0)])
    with pytest.raises(
        QuotaRefused, match=r"No location of .* may be read under preferred"
    ) as raised:
        exhausted.route(_request("preferred"), placement, cache_location=CACHE)
    assert raised.value.locations == (
        CACHE,
        f"location {P1} (canonical, s3/parquet)",
        f"location {P2} (serving, s3/parquet)",
    )
    mixed = Router(health={P1: "unavailable"}, measurements=[measurement(P2, 990.0)])
    with pytest.raises(ResolutionError) as raised_mixed:
        mixed.route(_request("preferred"), placement, cache_location=CACHE)
    assert not isinstance(raised_mixed.value, QuotaRefused)
    assert "reported unavailable" in str(raised_mixed.value) and "95%" in str(raised_mixed.value)


# The reader and registry gates ----------------------------------------------------------------


def test_a_location_without_an_installed_reader_is_refused(entry: TableEntry) -> None:
    other = location(P2, entry.parquet_sha256, role="serving", engine="duckdb")
    placement = _placement(entry, (P1, "canonical"), other)
    route = Router().route(_request("preferred"), placement, cache_location=CACHE)
    assert _order(route) == [P1]
    assert route.considered[1].refused_by == "reader"
    assert "no reader is installed for duckdb/parquet" in str(route.considered[1].refusal)


def test_the_provider_registry_refuses_inactive_and_unsupported_providers(
    entry: TableEntry,
) -> None:
    install_providers(
        {
            P1: example_provider(P1, status=ProviderStatus.INACTIVE),
            P2: example_provider(P2, object_storage=Evidence.UNSUPPORTED),
            P3: example_provider(P3, object_storage=Evidence.UNKNOWN, quotas=False),
        }
    )
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"), (P3, "serving"))
    route = Router().route(_request("preferred"), placement, cache_location=CACHE)
    assert _order(route) == [P3]
    refusals = {item.location.provider_id: item.refusal for item in route.considered}
    assert "inactive" in str(refusals[P1]) and "does not offer object-storage" in str(refusals[P2])
    assert route.considered[2].refused_by is None


# Quota ----------------------------------------------------------------------------------------


def test_large_reads_need_measured_headroom(entry: TableEntry) -> None:
    install_providers({P1: example_provider(P1), P2: example_provider(P2, quotas=False)})
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"))
    large = _request("preferred", size=LARGE_READ_BYTES)
    small = _request("preferred", size=LARGE_READ_BYTES - 1)
    router = Router(measurements=[measurement(P1, 850.0)])
    route = router.route(large, placement, cache_location=CACHE)
    # P2 is registered without quotas: nothing to exhaust. P1 is at 85%.
    assert _order(route) == [P2] and route.considered[0].refused_by == "quota"
    assert _order(router.route(small, placement, cache_location=CACHE)) == [P2, P1]
    unknown = Router()
    assert _order(unknown.route(large, placement, cache_location=CACHE)) == [P2]
    assert "unknown, which is not zero" in str(
        unknown.route(large, placement, cache_location=CACHE).considered[0].refusal
    )
    unregistered = _placement(entry, (P3, "canonical"))
    with pytest.raises(QuotaRefused, match="not registered"):
        unknown.route(_request(size=LARGE_READ_BYTES), unregistered, cache_location=CACHE)
    assert _order(unknown.route(_request(), unregistered, cache_location=CACHE)) == [P3]


def test_measurements_are_assessed_on_each_routed_miss(entry: TableEntry) -> None:
    install_providers({P1: example_provider(P1)})
    calls: list[int] = []

    def supplied() -> list[Measurement]:
        calls.append(1)
        return [measurement(P1, 10.0)]

    router = Router(measurements=supplied)
    placement = _placement(entry, (P1, "canonical"))
    router.route(_request(), placement, cache_location=CACHE)
    router.route(_request(), placement, cache_location=CACHE)
    router.route(_request(cached=True), placement, cache_location=CACHE)
    assert calls == [1, 1]
    broken = Router(measurements=[measurement(P2, 10.0)])
    with pytest.raises(ResolutionError, match="could not be assessed") as raised:
        broken.route(_request(), placement, cache_location=CACHE)
    assert isinstance(raised.value.__cause__, KeyError)


# Reading --------------------------------------------------------------------------------------


def _route(entry: TableEntry, policy: str, health: dict[str, str] | None = None) -> Route:
    placement = _placement(entry, (P1, "canonical"), (P2, "serving"), (P3, "serving"))
    return Router(health=health).route(_request(policy), placement, cache_location=CACHE)


def test_canonical_raises_the_location_s_error_and_tries_nothing_else(entry: TableEntry) -> None:
    tried: list[str] = []
    failure = ResolutionError("example failure", policy="canonical")

    def attempt(item: Location) -> str:
        tried.append(item.provider_id)
        raise failure

    with pytest.raises(ResolutionError) as raised:
        Router().read(_route(entry, "canonical"), attempt, cache_location=CACHE)
    assert raised.value is failure and tried == [P1]


def test_preferred_moves_on_only_after_a_location_failed(entry: TableEntry) -> None:
    tried: list[str] = []

    def attempt(item: Location) -> str:
        tried.append(item.provider_id)
        if item.provider_id == P1:
            raise ResolutionError("missing", policy="preferred")
        if item.provider_id == P2:
            raise VerificationFailed("other bytes", policy="preferred")
        return "read"

    chosen, value = Router().read(_route(entry, "preferred"), attempt, cache_location=CACHE)
    assert (chosen.provider_id, value) == (P3, "read") and tried == [P1, P2, P3]


def test_a_policy_refusal_stops_preferred(entry: TableEntry) -> None:
    tried: list[str] = []

    def attempt(item: Location) -> str:
        tried.append(item.provider_id)
        raise PolicyRefused("least privilege", policy="preferred")

    with pytest.raises(PolicyRefused, match="least privilege"):
        Router().read(_route(entry, "preferred"), attempt, cache_location=CACHE)
    assert tried == [P1]


def test_preferred_with_every_location_failing_names_each_and_keeps_the_cause(
    entry: TableEntry,
) -> None:
    cause = FileNotFoundError("missing")

    def attempt(item: Location) -> str:
        raise ResolutionError("missing", policy="preferred", cause=cause)

    route = _route(entry, "preferred", {P3: "unavailable"})
    with pytest.raises(ResolutionError, match="Every location of") as raised:
        Router().read(route, attempt, cache_location=CACHE)
    error = raised.value
    assert error.policy == "preferred" and error.__cause__ is cause
    assert error.locations == (
        CACHE,
        f"location {P1} (canonical, s3/parquet)",
        f"location {P2} (serving, s3/parquet)",
    )
    assert f"location {P3} (serving, s3/parquet): refused, it is reported unavailable" in str(error)
    assert "No other version is tried" in str(error)


def test_errors_name_only_logical_locations(entry: TableEntry, tmp_path: Path) -> None:
    router = Router(Targets({"DATA_PLATFORM_TARGET_EXAMPLE_A": f"local:{tmp_path}"}))
    with pytest.raises(ResolutionError) as raised:
        Router(health={P1: "unavailable"}).route(
            _request(), _placement(entry, (P1, "canonical")), cache_location=CACHE
        )
    assert str(tmp_path) not in str(raised.value)
    assert router.targets.providers() == ()
