"""The router: which location of a placement catalogue's table a read may use (ADR 0006).

A read of one table of a placement catalogue (:mod:`~data_platform_access.placements`) names the
dataset, the pinned catalogue identity (a full SHA-256, never "latest") and a policy. The router
decides, from the policy, the cache state, the table's size and locations, the readers installed
(:mod:`~data_platform_access.targets`), each provider's health and its quota assessment, which
locations may be read and in which order (:meth:`Router.route`), and then reads them in that
order with the caller's attempt, moving on only where the policy allows (:meth:`Router.read`):

* ``offline`` - the verified cache only. A miss is :class:`~data_platform_access.errors.
  NotInCache`; no health, quota, target or network object is consulted or built.
* ``canonical`` and ``local`` - the cache, then the table's one canonical location. After it
  failed, or when it is refused, nothing else is tried. ``local`` reads exactly as ``canonical``
  (it differs only where a federated query runs, :mod:`~data_platform_access.analytics`).
* ``preferred`` - the cache, then any of the table's locations (each has its own matching
  receipt, or the catalogue would not have been parsed), healthy before degraded before unknown,
  then by quota headroom, then in the catalogue's order. It moves to the next only after a
  location failed (an error reading it, or bytes that do not verify); never to another version.
* ``remote`` - the cache, then the one location the caller names by provider ID, and nothing
  else.
* ``hybrid`` - :class:`~data_platform_access.errors.PolicyNotSupported`, never replaced by
  another policy.

A cache hit consults nothing: no health, no quota, no target. On a miss, before a location is
read, it must pass these gates; a location that fails one is refused and never opened:

* **A reader** is installed for its engine and format.
* **The provider registry.** A provider registered with data-platform-connectors'
  ``install_providers`` that is ``inactive``, or that documents the reader's capability as
  ``unsupported``, is refused. The router never registers, activates or changes a provider.
* **Health**, an injectable input (a mapping or a callable from provider ID to
  :class:`Health`). The default is ``unknown``, and unknown is not healthy: it is tried, after
  the healthy and degraded locations. ``unavailable`` is refused.
* **Quota**, through connectors' ``assess`` over the measurements the deployment supplies (none
  by default) and data-platform-core's threshold policy (``gate``): at 95% of any quota a
  non-essential read is refused, at 85% a large read (:data:`LARGE_READ_BYTES` or more) is, and
  a large read needs every quota measured below 85%: unknown usage is unknown, never zero, and
  does not establish capacity. A provider that is not registered has unknown usage. A refusal
  raises :class:`~data_platform_access.errors.QuotaRefused`, naming the policy, the provider and
  the reason; nothing raises a quota, upgrades a plan or activates anything.

Every failure names the policy and every location tried (only logical names: provider, role,
engine and format), and keeps the underlying error as ``__cause__``. It carries no credential,
host, bucket, signed URL or query string.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal, TypeVar

from data_platform_connectors.providers.registry import PROVIDERS, assess
from data_platform_core.config.providers import (
    Action,
    Assessment,
    Basis,
    Evidence,
    Measurement,
    ProviderStatus,
    gate,
)

from data_platform_access.errors import (
    AccessError,
    NotInCache,
    PolicyRefused,
    QuotaRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.placements import Location, Placement, logical_name
from data_platform_access.policy import CANONICAL_READS, Policy, require_routed
from data_platform_access.targets import Targets, reader_for

LARGE_READ_BYTES = 16 * 1024 * 1024
"""The size from which a read is large: refused at 85% of a quota, and unless every quota of its
provider is measured below 85%."""

_SHA256 = re.compile(r"[0-9a-f]{64}")
T = TypeVar("T")


class Health(StrEnum):
    """What the deployment knows of a provider's availability now."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"
    """Reachable, with reduced service; tried after the healthy ones."""
    UNAVAILABLE = "unavailable"
    """Not reachable: refused, never tried."""
    UNKNOWN = "unknown"
    """Nothing is known: tried, after the healthy and degraded ones. Not healthy."""


_HEALTH_ORDER = {Health.HEALTHY: 0, Health.DEGRADED: 1, Health.UNKNOWN: 2}
_QUOTA_ORDER = {
    Action.OK: 0,
    Action.INFO: 1,
    Action.UNKNOWN: 2,
    Action.RESTRICT_LARGE: 3,
    Action.STOP_NON_ESSENTIAL: 4,
}

HealthSource = Callable[[str], Health | str] | Mapping[str, Health | str]
"""Each provider's health, by provider ID; a provider it does not know is ``unknown``."""
MeasurementSource = Iterable[Measurement] | Callable[[], Iterable[Measurement]]
"""The deployment's quota measurements (connectors' ``assess`` input), or what supplies them."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Request:
    """One read of one table of a placement catalogue: what the router decides from."""

    dataset_id: str
    catalog_sha256: str
    """The pinned placement catalogue identity: a full lowercase SHA-256."""
    policy: Policy
    size_bytes: int
    """The table's size, from its base catalogue entry."""
    cached: bool
    """Whether the verified cache holds the table (it is verified again when read)."""
    provider_id: str | None = None
    """The one location ``remote`` reads; named under ``remote`` only."""
    essential: bool = False
    """Whether the read is essential: only an essential read passes a quota at 95%. Research
    reads are not."""

    def __post_init__(self) -> None:
        if not isinstance(self.dataset_id, str) or not self.dataset_id:
            raise ValueError("A request names its dataset.")
        if not isinstance(self.catalog_sha256, str) or not _SHA256.fullmatch(self.catalog_sha256):
            raise ValueError("A request pins a full lowercase SHA-256, never a name or 'latest'.")
        object.__setattr__(self, "policy", require_routed(self.policy))
        if type(self.size_bytes) is not int or self.size_bytes < 0:
            raise ValueError("size_bytes is a nonnegative integer.")
        if type(self.cached) is not bool or type(self.essential) is not bool:
            raise TypeError("cached and essential are bools.")
        if self.policy is Policy.REMOTE:
            if self.provider_id is None:
                raise ValueError("The remote policy reads the one location the caller names.")
            logical_name(self.provider_id, "The named provider")
        elif self.provider_id is not None:
            raise ValueError("A provider is named under the remote policy only.")


Gate = Literal["reader", "registry", "health", "quota"]
"""The gate that refused a location: no reader installed, the provider registry, health, quota."""


@dataclass(frozen=True, slots=True)
class Assessed:
    """One location the policy allows, as the gates found it."""

    location: Location
    health: Health
    quota: Action
    """The worst action among its provider's quota assessments (``unknown`` for a provider that
    is not registered, ``ok`` for one registered without quotas)."""
    refused_by: Gate | None = None
    """The gate that refused it, or ``None`` when it may be read."""
    refusal: str | None = None
    """Why it was refused."""


@dataclass(frozen=True, slots=True)
class Route:
    """The router's decision for one request."""

    request: Request
    from_cache: bool
    """The verified cache holds the table: nothing else is consulted or read."""
    candidates: tuple[Location, ...]
    """The locations to read, in order; empty for a cache hit."""
    considered: tuple[Assessed, ...]
    """Every location the policy allows, with its gates' verdict."""

    @property
    def moves_on(self) -> bool:
        """Whether another candidate is read after one failed: under ``preferred`` only."""
        return self.request.policy is Policy.PREFERRED


def _subject(request: Request) -> str:
    return f"the table {request.dataset_id} at {request.catalog_sha256}"


def _percent(item: Assessment) -> str:
    ratio = item.ratio
    return "unknown" if ratio is None else f"{ratio:.0%}"


def _quota_reason(items: Sequence[Assessment], action: Action) -> str:
    """Name the quota that blocks the read: its metric and level, never a setting."""
    if action is Action.STOP_NON_ESSENTIAL:
        item = next(item for item in items if item.action is Action.STOP_NON_ESSENTIAL)
        return (
            f"quota {item.quota.metric} is at {_percent(item)}, at or above 95%, which refuses "
            "every non-essential operation"
        )
    item = next(item for item in items if not item.confirms_capacity)
    if item.ratio is None:
        level = "unknown, which is not zero and does not establish capacity"
    elif item.action in (Action.RESTRICT_LARGE, Action.STOP_NON_ESSENTIAL):
        level = f"at {_percent(item)}, at or above 85%"
    else:
        basis = item.measurement.basis.value if item.measurement else Basis.MEASURED.value
        level = f"at {_percent(item)} by a {basis} figure, which does not establish capacity"
    return f"quota {item.quota.metric} is {level}, so a large read is refused"


class Router:
    """Decides which location a placement catalogue's table is read from, and reads it.

    ``targets`` resolves provider IDs to readers from local settings (an empty
    :class:`~data_platform_access.targets.Targets` of the process environment when ``None``).
    ``health`` gives each provider's :class:`Health` (``unknown`` when ``None``, or for a
    provider it does not know). ``measurements`` are the quota measurements connectors'
    ``assess`` reads, or a callable that returns them (called on each routed miss, never for a
    cache hit); none means every quota is unknown. ``large_read_bytes`` is the size from which a
    read is large. Making a router reads and builds nothing.
    """

    def __init__(
        self,
        targets: Targets | None = None,
        *,
        health: HealthSource | None = None,
        measurements: MeasurementSource = (),
        large_read_bytes: int = LARGE_READ_BYTES,
    ) -> None:
        if targets is not None and not isinstance(targets, Targets):
            raise TypeError("targets is a Targets.")
        if health is not None and not (isinstance(health, Mapping) or callable(health)):
            raise TypeError("health is a mapping or a callable from provider ID to Health.")
        if not callable(measurements):
            if isinstance(measurements, str | bytes) or not isinstance(measurements, Iterable):
                raise TypeError("measurements is an iterable of Measurement, or a callable.")
            measurements = tuple(measurements)
        if type(large_read_bytes) is not int or large_read_bytes < 1:
            raise ValueError("large_read_bytes is a positive integer.")
        self._targets = Targets() if targets is None else targets
        self._health = health
        self._measurements = measurements
        self._large = large_read_bytes

    @property
    def targets(self) -> Targets:
        """Where provider IDs are resolved to readers."""
        return self._targets

    @property
    def large_read_bytes(self) -> int:
        return self._large

    def health(self, provider_id: str) -> Health:
        """The provider's health: ``unknown`` unless the health input says otherwise."""
        source = self._health
        if source is None:
            return Health.UNKNOWN
        if isinstance(source, Mapping):
            value = source.get(provider_id, Health.UNKNOWN)
        else:
            value = source(provider_id)
        try:
            return Health(value)
        except ValueError:
            names = ", ".join(item.value for item in Health)
            raise ValueError(f"The health of {provider_id} is one of {names}.") from None

    def _assessments(self) -> list[Assessment]:
        source = self._measurements
        items = source() if callable(source) else source
        return assess(items)

    def _assess(
        self,
        location: Location,
        request: Request,
        assessments: list[Assessment],
    ) -> Assessed:
        provider_id = location.provider_id
        health = self.health(provider_id)
        large = request.size_bytes >= self._large
        registered = provider_id in PROVIDERS
        mine = [item for item in assessments if item.provider_id == provider_id]
        if registered:
            verdict = gate(mine, essential=request.essential, large=large)
            worst = max(
                (item.action for item in mine), key=_QUOTA_ORDER.__getitem__, default=Action.OK
            )
        else:
            verdict = Action.RESTRICT_LARGE if large else Action.OK
            worst = Action.UNKNOWN
        spec = reader_for(location.engine, location.format)
        if spec is None:
            reason = f"no reader is installed for {location.engine}/{location.format} locations"
            return Assessed(location, health, worst, "reader", reason)
        if registered:
            provider = PROVIDERS[provider_id]
            if provider.status is ProviderStatus.INACTIVE:
                reason = (
                    "the provider is inactive in the provider registry, and a read never "
                    "activates one"
                )
                return Assessed(location, health, worst, "registry", reason)
            if provider.evidence(spec.capability) is Evidence.UNSUPPORTED:
                reason = f"the provider does not offer {spec.capability.value}"
                return Assessed(location, health, worst, "registry", reason)
        if health is Health.UNAVAILABLE:
            return Assessed(location, health, worst, "health", "it is reported unavailable")
        if verdict in (Action.STOP_NON_ESSENTIAL, Action.RESTRICT_LARGE):
            if registered:
                reason = _quota_reason(mine, verdict)
            else:
                reason = (
                    "its provider is not registered in the provider registry, so its quota "
                    "usage is unknown, which is not zero and does not establish capacity for a "
                    "large read"
                )
            return Assessed(location, health, worst, "quota", reason)
        return Assessed(location, health, worst)

    def route(self, request: Request, placement: Placement, *, cache_location: str) -> Route:
        """Decide which locations ``request`` may read, and in which order.

        ``placement`` is the table in the pinned placement catalogue; ``cache_location`` names
        the cache in errors. A cache hit returns at once. Otherwise ``offline`` raises
        :class:`~data_platform_access.errors.NotInCache`; ``canonical`` and ``remote`` allow
        one location and raise when it is refused (:class:`~data_platform_access.errors.
        QuotaRefused` for a quota, :class:`~data_platform_access.errors.ResolutionError`
        otherwise); ``preferred`` keeps every location that passes the gates, in order, and
        raises when none does. Nothing is read or built here.
        """
        if not isinstance(request, Request) or not isinstance(placement, Placement):
            raise TypeError("A route is decided for a Request and the table's Placement.")
        if (
            placement.dataset_id != request.dataset_id
            or placement.catalog_sha256 != request.catalog_sha256
        ):
            raise ValueError("The placement is not the requested table at the pinned version.")
        policy = request.policy
        if request.cached:
            return Route(request, True, (), ())
        if policy is Policy.OFFLINE:
            raise NotInCache(
                f"{_subject(request).capitalize()} is not in the cache, and the offline policy "
                "reads nothing else.",
                policy=policy,
                locations=(cache_location,),
            )
        if policy in CANONICAL_READS:
            allowed: tuple[Location, ...] = (placement.canonical,)
        elif policy is Policy.REMOTE:
            assert request.provider_id is not None
            named = placement.named(request.provider_id)
            if named is None:
                raise ResolutionError(
                    f"The placement catalogue lists no location of {_subject(request)} at "
                    f"provider {request.provider_id}; under remote only the named location is "
                    "read, and no other is tried. Nothing was requested.",
                    policy=policy,
                    locations=(cache_location,),
                )
            allowed = (named,)
        else:
            allowed = placement.locations
        try:
            assessments = self._assessments()
        except (KeyError, ValueError) as error:
            raise ResolutionError(
                f"The quota measurements could not be assessed ({type(error).__name__}); "
                "nothing was requested.",
                policy=policy,
                locations=(cache_location,),
                cause=error,
            ) from error
        considered = tuple(self._assess(item, request, assessments) for item in allowed)
        eligible = [item for item in considered if item.refused_by is None]
        if not eligible:
            raise self._refused(request, considered, cache_location)
        order = {item.location.provider_id: index for index, item in enumerate(considered)}
        eligible.sort(
            key=lambda item: (
                _HEALTH_ORDER[item.health],
                _QUOTA_ORDER[item.quota],
                order[item.location.provider_id],
            )
        )
        return Route(request, False, tuple(item.location for item in eligible), considered)

    @staticmethod
    def _refused(
        request: Request, considered: tuple[Assessed, ...], cache_location: str
    ) -> AccessError:
        """The error for a request whose every allowed location was refused by a gate."""
        policy = request.policy
        reasons = "; ".join(f"{item.location.label}: {item.refusal}" for item in considered)
        if policy is Policy.PREFERRED:
            what = f"no location of {_subject(request)} may be read under preferred"
        else:
            which = "canonical" if policy in CANONICAL_READS else "named"
            what = (
                f"{_subject(request).capitalize()} is read from its {which} location only under "
                f"{policy.value}, and it is refused"
            )
        message = (
            f"{what} ({reasons}). Nothing was requested, no other location or version is "
            "tried, and no quota or provider was changed."
        )
        locations = (cache_location, *(item.location.label for item in considered))
        quota = all(item.refused_by == "quota" for item in considered)
        error_type = QuotaRefused if quota else ResolutionError
        return error_type(message[0].upper() + message[1:], policy=policy, locations=locations)

    def read(
        self, route: Route, attempt: Callable[[Location], T], *, cache_location: str
    ) -> tuple[Location, T]:
        """Read the route's candidates in order with ``attempt``; return the first success.

        ``attempt`` reads one location (into the verified cache) and returns what the caller
        needs. Under ``canonical`` and ``remote`` its error is raised as it is: nothing else is
        tried. Under ``preferred`` a :class:`~data_platform_access.errors.ResolutionError` or
        :class:`~data_platform_access.errors.VerificationFailed` moves on to the next
        candidate; a :class:`~data_platform_access.errors.PolicyRefused` (the client's own
        limits, or least privilege) stops the read. When every candidate failed, the error
        names the policy and every location tried, and keeps the last failure's cause.
        """
        if not isinstance(route, Route) or route.from_cache:
            raise ValueError("Only a route that reads a location is read.")
        tried = [cache_location]
        failures: list[tuple[Location, AccessError]] = []
        for location in route.candidates:
            tried.append(location.label)
            try:
                return location, attempt(location)
            except PolicyRefused:
                raise
            except (ResolutionError, VerificationFailed) as error:
                if not route.moves_on:
                    raise
                failures.append((location, error))
        request = route.request
        outcomes = [f"{location.label}: {type(error).__name__}" for location, error in failures]
        outcomes += [
            f"{item.location.label}: refused, {item.refusal}"
            for item in route.considered
            if item.refused_by is not None
        ]
        last = failures[-1][1]
        raise ResolutionError(
            f"Every location of {_subject(request)} that preferred may read failed "
            f"({'; '.join(outcomes)}). No other version is tried.",
            policy=request.policy,
            locations=tuple(tried),
            cause=last.__cause__ if last.__cause__ is not None else last,
        )
