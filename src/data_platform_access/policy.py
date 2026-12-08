"""Retrieval policies: every call names where it may read.

A policy is chosen per call (or once per client) and never changes during the call. This
version implements three for every read:

* ``offline`` reads the verified local cache only. A miss is :class:`~data_platform_access.
  errors.NotInCache`; no location is opened and no network client is built.
* ``canonical`` (the default) reads the cache, then exactly one location: the accepted
  canonical archive, or for raw files the transport the caller selected. That location is
  opened only on a miss, and after a failure nothing else is tried.
* ``local`` (A10b) reads exactly as ``canonical`` (:data:`CANONICAL_READS`), and a federated
  query (:mod:`~data_platform_access.analytics`) under it runs in a locked-down local DuckDB.
  Its records name ``local`` as their policy.

The other three names are defined so that callers and records can name them, but they are
refused with :class:`~data_platform_access.errors.PolicyNotSupported` - never lowered to a
policy that is implemented. No policy contacts an original source provider.

A table of a placement catalogue (version 4, :mod:`~data_platform_access.placements`) is read
through :mod:`~data_platform_access.router`, which implements two more (:data:`ROUTED_POLICIES`):

* ``preferred`` reads the cache, then any location of the table whose receipt matches, ordered
  by provider health and quota; it moves to the next one only after a location failed.
* ``remote`` reads the cache, then the one location the caller names, and nothing else.

``hybrid`` stays refused there too. Every other read keeps the three policies above.
"""

from __future__ import annotations

from enum import StrEnum

from data_platform_access.errors import PolicyNotSupported, PolicyRefused, shown


class Policy(StrEnum):
    """Where a retrieval may read, named explicitly (ADR 0006)."""

    OFFLINE = "offline"
    """The verified local cache only."""
    CANONICAL = "canonical"
    """The cache, then the one canonical location (or the selected raw transport)."""
    LOCAL = "local"
    """As ``canonical``, executing any federated query in a locked-down local DuckDB."""
    PREFERRED = "preferred"
    """The cache, then any location with a matching receipt (not implemented)."""
    REMOTE = "remote"
    """An explicitly named location, executing there (not implemented)."""
    HYBRID = "hybrid"
    """Several named locations in one query, when authorised (not implemented)."""


DEFAULT_POLICY = Policy.CANONICAL
"""The policy a client uses when none is given."""
SUPPORTED_POLICIES = frozenset({Policy.OFFLINE, Policy.CANONICAL, Policy.LOCAL})
"""The policies this version implements; every other one is refused."""
ROUTED_POLICIES = frozenset(
    {Policy.OFFLINE, Policy.CANONICAL, Policy.LOCAL, Policy.PREFERRED, Policy.REMOTE}
)
"""The policies a read of a placement catalogue's table implements, through the router."""
CANONICAL_READS = frozenset({Policy.CANONICAL, Policy.LOCAL})
"""The policies that read the cache, then the one canonical location: ``local`` reads exactly as
``canonical``, and differs only where a federated query runs."""


def parse_policy(value: Policy | str) -> Policy:
    """Return the policy named exactly ``value``.

    Only the exact lowercase names are accepted: ``"Offline"``, ``" offline"`` or the member
    name ``"OFFLINE"`` are refused with :class:`~data_platform_access.errors.PolicyRefused`
    rather than guessed. Any other type raises :class:`TypeError`.
    """
    if isinstance(value, Policy):
        return value
    if not isinstance(value, str):
        raise TypeError(f"A retrieval policy is a Policy or its name, not {type(value).__name__}.")
    try:
        return Policy(value)
    except ValueError:
        names = ", ".join(policy.value for policy in Policy)
        raise PolicyRefused(
            f"Unknown retrieval policy {shown(value)}; the policies are {names}.", policy=value
        ) from None


def require_supported(value: Policy | str) -> Policy:
    """Return the policy named ``value`` if this version implements it.

    A defined policy that is not implemented raises :class:`~data_platform_access.errors.
    PolicyNotSupported`, before anything is read: it is never replaced by another policy.
    """
    policy = parse_policy(value)
    if policy not in SUPPORTED_POLICIES:
        supported = ", ".join(item.value for item in Policy if item in SUPPORTED_POLICIES)
        raise PolicyNotSupported(
            f"Retrieval policy {policy.value} is not implemented in this version, which "
            f"implements {supported}; it is refused rather than replaced by another policy.",
            policy=policy,
        )
    return policy


def require_routed(value: Policy | str) -> Policy:
    """Return the policy named ``value`` if the router implements it for placement catalogues.

    ``hybrid`` raises :class:`~data_platform_access.errors.PolicyNotSupported`, before
    anything is read; it is never replaced by another policy.
    """
    policy = parse_policy(value)
    if policy not in ROUTED_POLICIES:
        routed = ", ".join(item.value for item in Policy if item in ROUTED_POLICIES)
        raise PolicyNotSupported(
            f"Retrieval policy {policy.value} is not implemented for placement catalogues in "
            f"this version, which implements {routed}; it is refused rather than replaced by "
            "another policy.",
            policy=policy,
        )
    return policy
