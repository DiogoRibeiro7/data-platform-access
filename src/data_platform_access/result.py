"""What every retrieval returns: the value and the evidence of where it came from.

A :class:`Retrieved` pairs a value (an Arrow table, a path, a record batch iterator...) with
:class:`RetrievalMetadata`: the resolved version, the location's provider, role and transport,
the policy, whether the bytes came from the cache, and the fact that they were verified. The
metadata's :meth:`~RetrievalMetadata.describe` is a versioned, JSON-ready record
(``schema_version`` 1); a new field or meaning is a new schema version.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Generic, Literal, TypeVar, get_args

from data_platform_access.policy import Policy

SCHEMA_VERSION = 1
"""The version of :meth:`RetrievalMetadata.describe`'s record."""

Role = Literal["canonical", "serving"]
"""What the location holds: the accepted canonical copy, or a serving copy made from it."""
Transport = Literal["cache", "archive", "mirror", "registry"]
"""How the bytes were obtained: the verified cache, the curated archive, the private raw mirror,
or the public registry at a pinned commit."""
ROLES: tuple[str, ...] = get_args(Role)
TRANSPORTS: tuple[str, ...] = get_args(Transport)

_SHA256 = re.compile(r"[0-9a-f]{64}")
_PROVIDER = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")

T = TypeVar("T")


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


@dataclass(frozen=True, slots=True, kw_only=True)
class RetrievalMetadata:
    """The evidence of one verified retrieval, recorded with its result.

    Fields are keyword-only. Construction validates every field, so a record cannot claim an
    unverified read, a version that is not a full SHA-256, or an offline read that did not
    come from the cache.
    """

    schema_version: int = SCHEMA_VERSION
    """Always :data:`SCHEMA_VERSION`."""
    dataset_id: str | None
    """The dataset, or ``None`` for a raw object resolved by its SHA-256 alone."""
    catalog_sha256: str | None
    """The catalogue identity the version was resolved through; ``None`` for a raw object."""
    artifact_sha256: str
    """The SHA-256 of the bytes returned: the Parquet artifact or the raw object."""
    size_bytes: int
    """Their exact length."""
    policy: Policy
    """The policy the call ran under."""
    provider_id: str
    """The provider of the location read (``local`` for the cache)."""
    role: Role
    transport: Transport
    from_cache: bool
    """Whether the bytes were read from the verified cache, without any fetch."""
    verified: Literal[True]
    """Always ``True``: nothing unverified is returned, so nothing unverified is described."""
    least_privilege: bool | None
    """Whether the location was read with a read-only credential (``False`` when it fell back
    to a broader one), or ``None`` when no credential was used."""

    def __post_init__(self) -> None:
        _require(
            type(self.schema_version) is int and self.schema_version == SCHEMA_VERSION,
            f"RetrievalMetadata writes schema version {SCHEMA_VERSION} only.",
        )
        _require(
            self.dataset_id is None or (isinstance(self.dataset_id, str) and bool(self.dataset_id)),
            "dataset_id is a nonempty string or None.",
        )
        for name in ("catalog_sha256", "artifact_sha256"):
            value = getattr(self, name)
            if name == "catalog_sha256" and value is None:
                continue
            _require(
                isinstance(value, str) and _SHA256.fullmatch(value) is not None,
                f"{name} is a full lowercase SHA-256, never a name such as 'latest'.",
            )
        _require(
            type(self.size_bytes) is int and self.size_bytes >= 0,
            "size_bytes is a nonnegative integer.",
        )
        _require(isinstance(self.policy, Policy), "policy is a Policy.")
        _require(
            isinstance(self.provider_id, str) and _PROVIDER.fullmatch(self.provider_id) is not None,
            "provider_id is a lowercase provider identifier.",
        )
        _require(self.role in ROLES, f"role is one of {', '.join(ROLES)}.")
        _require(self.transport in TRANSPORTS, f"transport is one of {', '.join(TRANSPORTS)}.")
        _require(type(self.from_cache) is bool, "from_cache is a bool.")
        _require(
            self.from_cache == (self.transport == "cache"),
            "from_cache is true exactly when the transport is the cache.",
        )
        _require(
            self.policy is not Policy.OFFLINE or self.from_cache,
            "an offline retrieval always comes from the cache.",
        )
        _require(self.verified is True, "only verified retrievals are recorded.")
        _require(
            self.least_privilege is None or type(self.least_privilege) is bool,
            "least_privilege is a bool or None.",
        )

    def describe(self) -> dict[str, object]:
        """Return the JSON-ready record, in a fixed key order."""
        return {
            "schema_version": self.schema_version,
            "dataset_id": self.dataset_id,
            "catalog_sha256": self.catalog_sha256,
            "artifact_sha256": self.artifact_sha256,
            "size_bytes": self.size_bytes,
            "policy": self.policy.value,
            "provider_id": self.provider_id,
            "role": self.role,
            "transport": self.transport,
            "from_cache": self.from_cache,
            "verified": self.verified,
            "least_privilege": self.least_privilege,
        }


@dataclass(frozen=True, slots=True)
class Retrieved(Generic[T]):
    """A verified value and the metadata of every retrieval that produced it.

    ``metadata`` is one record for a single artifact, or a nonempty tuple when the value
    combines several (raw files materialised from contracts, partitions read from shards).
    """

    value: T
    metadata: RetrievalMetadata | tuple[RetrievalMetadata, ...]

    def __post_init__(self) -> None:
        records = self.metadata if isinstance(self.metadata, tuple) else (self.metadata,)
        _require(
            bool(records) and all(isinstance(item, RetrievalMetadata) for item in records),
            "metadata is a RetrievalMetadata or a nonempty tuple of them.",
        )

    @property
    def records(self) -> tuple[RetrievalMetadata, ...]:
        """The metadata as a tuple, whichever form it has."""
        return self.metadata if isinstance(self.metadata, tuple) else (self.metadata,)

    def describe(self) -> dict[str, object]:
        """Return ``{"metadata": ...}``: one record, or a list of them, as the field holds."""
        if isinstance(self.metadata, tuple):
            return {"metadata": [item.describe() for item in self.metadata]}
        return {"metadata": self.metadata.describe()}
