"""Retrieval policies: every call names where it may read.

A policy is chosen per call (or once per client) and never changes during the call. This
version implements two:

* ``offline`` reads the verified local cache only. A miss is :class:`~data_platform_access.
  errors.NotInCache`; no location is opened and no network client is built.
* ``canonical`` (the default) reads the cache, then exactly one location: the accepted
  canonical archive, or for raw files the transport the caller selected. That location is
  opened only on a miss, and after a failure nothing else is tried.

The other four names are defined so that callers and records can name them, but they are
refused with :class:`~data_platform_access.errors.PolicyNotSupported` - never lowered to a
policy that is implemented. No policy contacts an original source provider.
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
    """As ``canonical``, executing any query in local DuckDB (not implemented)."""
    PREFERRED = "preferred"
    """The cache, then any location with a matching receipt (not implemented)."""
    REMOTE = "remote"
    """An explicitly named location, executing there (not implemented)."""
    HYBRID = "hybrid"
    """Several named locations in one query, when authorised (not implemented)."""


DEFAULT_POLICY = Policy.CANONICAL
"""The policy a client uses when none is given."""
SUPPORTED_POLICIES = frozenset({Policy.OFFLINE, Policy.CANONICAL})
"""The policies this version implements; every other one is refused."""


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
