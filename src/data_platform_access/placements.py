"""Placement catalogues: catalogue manifest schema version 4, the verified locations of a version.

A placement catalogue (ADR 0005) names one **base catalogue** - a lakehouse catalogue of schema
version 1 (``catalog/v1``) or 2 (``catalog/v2``), by its full SHA-256 - and lists, for every
table of that base, the **locations** that hold it. It is canonical JSON, stored immutable at
``catalog/v4/<sha256>.json`` under the lakehouse's manifest size limit, and its SHA-256 is its
identity: a new catalogue identity that a research project pins like any other. It copies none of
the base's table entries, so the lakehouse's parsers, the v1 and v2 key layouts and every
existing identity stay exactly as they are; adding, removing or changing a location makes a new
placement identity, and the table hashes do not change::

    {"base": {"catalog_sha256": "<64 hex>", "namespace": "catalog/v2"},
     "schema_version": 4,
     "tables": [{"content_sha256": "<64 hex>", "dataset_id": "example.counts",
                 "parquet_sha256": "<64 hex>",
                 "locations": [{"engine": "s3", "format": "parquet", "provider_id": "example-a",
                                "receipt": {"parquet_sha256": "<64 hex>",
                                            "reference": "<64 hex>"},
                                "role": "canonical"},
                               {"engine": "example-sql", "format": "table",
                                "provider_id": "example-b",
                                "receipt": {"content_sha256": "<64 hex>",
                                            "reference": "<64 hex>"},
                                "role": "serving"}]}]}

A table records its Parquet artifact's SHA-256 (``parquet_sha256``, its base entry's) and its
**canonical content hash** (``content_sha256``): data-platform-core's ``canonical_sha256`` over
the column names and rows of the table's canonical Parquet, read as the lakehouse's
``archive.source`` reads a ``SourceTable`` (connectors' ``read_parquet_rows``), which is the hash
connectors' publication plans compute, their verification gates recompute over the rows read
back, and their acceptance ledgers record (:mod:`~data_platform_access.content` computes it).
Neither base version records it, so the placement catalogue does: the key is always written,
``null`` for a table that records none, and it is part of the canonical form and so of the
identity. It is optional, and required as soon as the table lists a location whose receipt
verified content. :meth:`DataClient.verify_placements
<data_platform_access.client.DataClient.verify_placements>` proves it against the canonical
Parquet independently.

A **location** has exactly a logical ``provider_id``, an ``engine``, a ``format``, a ``role``
(``canonical`` or ``serving``) and a ``receipt``. The first three are logical names (lowercase
words of letters and digits joined by hyphens); no key or value may hold an endpoint, bucket,
host, URL, account or project identifier, or credential, and values shaped like one are refused.
A provider ID is resolved to a physical target from local settings only
(:mod:`~data_platform_access.targets`), never from the catalogue.

A **receipt** is the evidence of an independent verification: exactly the hash it verified,
under the name of what it verified (``parquet_sha256`` for the Parquet artifact's bytes,
``content_sha256`` for the table's canonical content hash), and a ``reference``: the SHA-256 of
the receipt record itself, which says where the evidence is kept without naming any location. A
location without a receipt that matches its table is refused when the catalogue is parsed, so it
is never listed:

* each table has exactly one ``canonical`` location, of format ``parquet``, whose receipt is the
  table's Parquet artifact SHA-256 (``TableEntry.parquet_sha256`` of its base entry);
* a location of format ``parquet`` (a byte-identical copy of the artifact, which every read
  verifies again) has a ``parquet_sha256`` receipt for the table's artifact;
* a ``content_sha256`` receipt is allowed only on a ``serving`` location whose format is not
  ``parquet`` (a copy in another engine, read as rows), and it must equal the table's
  ``content_sha256``. Every read of such a copy verifies its rows again
  (:func:`~data_platform_access.content.verify_rows`).

:func:`encode` is pure and deterministic: tables in dataset order, each table's locations with
the canonical one first and then by provider, the lakehouse's canonical JSON. :func:`parse` (and
its two steps, :func:`read_manifest` and :func:`bind`) checks the size limit, the identity, the
canonical form and every rule above, then binds the catalogue to its base: every table of the
base, and only those, with the same Parquet SHA-256 (a disagreement is refused, never
substituted). The base is resolved by the caller (the client: from the cache, then the archive,
as every catalogue read under the call's policy). Nothing here reads a file or opens a location;
access never writes a catalogue to a hosted archive.

Errors are :class:`PlacementError`, a :class:`ValueError` like the lakehouse's
``ResearchDataError``; their messages name the field, the table and the location's position,
never the value refused.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast, get_args

from data_platform_lakehouse.archive.catalogue import (
    CATALOG_PREFIX,
    DATASET_ID,
    GENERIC_CATALOG_PREFIX,
    MAX_MANIFEST,
    TableEntry,
    canonical,
)

from data_platform_access.result import Role

SCHEMA_VERSION = 4
"""The catalogue manifest schema version of a placement catalogue."""
PREFIX = "catalog/v4"
"""The key prefix of placement catalogues: ``catalog/v4/<sha256>.json``."""
MAX_MANIFEST_BYTES = MAX_MANIFEST
"""The lakehouse's manifest size limit, which a placement catalogue shares."""
MAX_LOCATIONS = 16
"""The most locations one table may list."""
BASE_NAMESPACES: dict[str, int] = {CATALOG_PREFIX: 1, GENERIC_CATALOG_PREFIX: 2}
"""The namespaces a base catalogue may be in, and their manifest schema versions."""
Namespace = Literal["catalog/v1", "catalog/v2"]
Verified = Literal["parquet_sha256", "content_sha256"]
"""What a receipt verified: the Parquet artifact's bytes, or the table's canonical content."""
ROLES: tuple[str, ...] = get_args(Role)
VERIFIED: tuple[str, ...] = get_args(Verified)
CANONICAL_FORMAT = "parquet"
"""The format of every canonical location, and of every copy verified by its bytes."""

_SHA256 = re.compile(r"[0-9a-f]{64}")
_NAME = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_MAX_NAME = 63
_MAX_WORD = 24
_DIGITS = re.compile(r"[0-9]{6,}")
_HEX = re.compile(r"[0-9a-f]{12,}")
_MANIFEST_KEYS = frozenset({"schema_version", "base", "tables"})
_BASE_KEYS = frozenset({"namespace", "catalog_sha256"})
_TABLE_KEYS = frozenset({"dataset_id", "parquet_sha256", "content_sha256", "locations"})
_LOCATION_KEYS = frozenset({"provider_id", "engine", "format", "role", "receipt"})


class PlacementError(ValueError):
    """A placement catalogue, or a location or receipt in it, is refused.

    The message names the field and where it is, never the refused value.
    """


def _sha256(value: object, what: str) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise PlacementError(f"{what} is a full lowercase SHA-256 (64 hexadecimal digits).")
    return value


def logical_name(value: object, what: str) -> str:
    """Return ``value`` if it is a logical name, or raise :class:`PlacementError`.

    A logical name is at most 63 characters: lowercase words of letters and digits joined by
    single hyphens, each word at most 24 characters. A word of six or more digits (an account
    or project number) or a run of twelve or more hexadecimal digits with a digit among them (an
    account or key identifier) is refused as well; a URL, a host, an e-mail address, a path or a
    key with uppercase letters cannot match at all. ``what`` names the value in the message;
    the value itself is never shown.
    """
    if not isinstance(value, str) or len(value) > _MAX_NAME or _NAME.fullmatch(value) is None:
        raise PlacementError(
            f"{what} is a logical name: lowercase letters and digits in words joined by "
            f"hyphens, at most {_MAX_NAME} characters. It never holds an endpoint, bucket, "
            "host, URL, account or project identifier, or credential."
        )
    for word in value.split("-"):
        if (
            len(word) > _MAX_WORD
            or _DIGITS.search(word) is not None
            or any(any(char.isdigit() for char in run) for run in _HEX.findall(word))
        ):
            raise PlacementError(
                f"{what} is shaped like an account, project or key identifier, not a logical "
                "name; physical targets come from local settings, never from a catalogue."
            )
    return value


@dataclass(frozen=True, slots=True)
class Receipt:
    """The evidence of an independent verification of one location's copy."""

    verified: Verified
    """What was verified: ``parquet_sha256`` (the artifact's bytes) or ``content_sha256``."""
    sha256: str
    """The hash the verification found."""
    reference: str
    """The SHA-256 of the receipt record: where the evidence is, without naming a location."""

    def __post_init__(self) -> None:
        if self.verified not in VERIFIED:
            raise PlacementError(f"A receipt verified one of {', '.join(VERIFIED)}.")
        _sha256(self.sha256, f"The receipt's {self.verified}")
        _sha256(self.reference, "The receipt's reference")

    def describe(self) -> dict[str, object]:
        """Return the receipt as the catalogue holds it."""
        return {self.verified: self.sha256, "reference": self.reference}


@dataclass(frozen=True, slots=True)
class Location:
    """One place that holds a table: a logical provider, engine and format, a role, a receipt."""

    provider_id: str
    engine: str
    format: str
    role: Role
    receipt: Receipt

    def __post_init__(self) -> None:
        logical_name(self.provider_id, "A location's provider_id")
        logical_name(self.engine, "A location's engine")
        logical_name(self.format, "A location's format")
        if self.role not in ROLES:
            raise PlacementError(f"A location's role is one of {', '.join(ROLES)}.")
        if not isinstance(self.receipt, Receipt):
            raise PlacementError("A location's receipt is a Receipt.")
        if self.receipt.verified == "parquet_sha256" and self.format != CANONICAL_FORMAT:
            raise PlacementError(
                "A receipt of the Parquet artifact's bytes verifies a location of format "
                f"{CANONICAL_FORMAT} only."
            )
        if self.role == "canonical" and (
            self.format != CANONICAL_FORMAT or self.receipt.verified != "parquet_sha256"
        ):
            raise PlacementError(
                f"A canonical location holds the Parquet artifact: its format is "
                f"{CANONICAL_FORMAT} and its receipt verified parquet_sha256."
            )
        if self.receipt.verified == "content_sha256" and self.format == CANONICAL_FORMAT:
            raise PlacementError(
                f"A location of format {CANONICAL_FORMAT} is a copy of the Parquet artifact: its "
                "receipt verified parquet_sha256. A content_sha256 receipt verifies a serving "
                f"copy in another format."
            )

    @property
    def label(self) -> str:
        """How errors and results name the location: logical names only, never a target."""
        return f"location {self.provider_id} ({self.role}, {self.engine}/{self.format})"

    def describe(self) -> dict[str, object]:
        """Return the location as the catalogue holds it."""
        return {
            "provider_id": self.provider_id,
            "engine": self.engine,
            "format": self.format,
            "role": self.role,
            "receipt": self.receipt.describe(),
        }


def _order(location: Location) -> tuple[int, str]:
    """The canonical order of a table's locations: the canonical one, then by provider."""
    return (0 if location.role == "canonical" else 1, location.provider_id)


@dataclass(frozen=True, slots=True)
class TablePlacement:
    """The locations of one table of the base, named by its dataset ID and Parquet SHA-256."""

    dataset_id: str
    parquet_sha256: str
    locations: tuple[Location, ...]
    content_sha256: str | None = None
    """The table's canonical content hash (:mod:`~data_platform_access.content`), or ``None``
    when the catalogue records none; required when a location's receipt verified content."""

    def __post_init__(self) -> None:
        if not isinstance(self.dataset_id, str) or DATASET_ID.fullmatch(self.dataset_id) is None:
            raise PlacementError("A table is named by its dataset ID, '<source>.<table>'.")
        name = self.dataset_id
        _sha256(self.parquet_sha256, f"The parquet_sha256 of {name}")
        if self.content_sha256 is not None:
            _sha256(self.content_sha256, f"The content_sha256 of {name}")
        if not isinstance(self.locations, tuple) or not all(
            isinstance(item, Location) for item in self.locations
        ):
            raise PlacementError(f"The locations of {name} are a tuple of Location.")
        if not 1 <= len(self.locations) <= MAX_LOCATIONS:
            raise PlacementError(f"{name} lists between 1 and {MAX_LOCATIONS} locations.")
        providers = [item.provider_id for item in self.locations]
        if len(set(providers)) != len(providers):
            raise PlacementError(f"{name} lists a provider more than once.")
        canonical_count = sum(item.role == "canonical" for item in self.locations)
        if canonical_count != 1:
            raise PlacementError(
                f"{name} has exactly one canonical location (it lists {canonical_count})."
            )
        for number, item in enumerate(self.locations, 1):
            receipt = item.receipt
            if receipt.verified == "parquet_sha256" and receipt.sha256 != self.parquet_sha256:
                raise PlacementError(
                    f"Location {number} of {name} ({item.provider_id}) has a receipt for other "
                    "Parquet bytes than the table's; a copy without a matching receipt is not "
                    "listed."
                )
            if receipt.verified == "content_sha256" and self.content_sha256 is None:
                raise PlacementError(
                    f"Location {number} of {name} ({item.provider_id}) has a content_sha256 "
                    "receipt, and the table records no content_sha256 to verify it against; a "
                    "table with a content receipt records its canonical content hash."
                )
            if receipt.verified == "content_sha256" and receipt.sha256 != self.content_sha256:
                raise PlacementError(
                    f"Location {number} of {name} ({item.provider_id}) has a receipt for other "
                    "content than the table's content_sha256; a serving copy without a matching "
                    "receipt is not listed."
                )

    @property
    def canonical(self) -> Location:
        """The one canonical location."""
        return next(item for item in self.locations if item.role == "canonical")

    def describe(self) -> dict[str, object]:
        """Return the table's placement as the catalogue holds it, locations in order.

        ``content_sha256`` is always written: ``None`` (``null``) when the table records none.
        """
        return {
            "dataset_id": self.dataset_id,
            "parquet_sha256": self.parquet_sha256,
            "content_sha256": self.content_sha256,
            "locations": [item.describe() for item in sorted(self.locations, key=_order)],
        }


@dataclass(frozen=True, slots=True)
class BaseCatalogue:
    """The lakehouse catalogue (version 1 or 2) a placement catalogue places the tables of."""

    namespace: Namespace
    catalog_sha256: str

    def __post_init__(self) -> None:
        if self.namespace not in BASE_NAMESPACES:
            raise PlacementError(
                f"A base catalogue is in {' or '.join(BASE_NAMESPACES)}, a catalogue of "
                "schema version 1 or 2."
            )
        _sha256(self.catalog_sha256, "The base catalogue's catalog_sha256")

    @property
    def schema_version(self) -> int:
        """The base's manifest schema version: 1 or 2."""
        return BASE_NAMESPACES[self.namespace]

    def describe(self) -> dict[str, object]:
        return {"namespace": self.namespace, "catalog_sha256": self.catalog_sha256}


@dataclass(frozen=True, slots=True)
class PlacementManifest:
    """A placement catalogue read and checked on its own, not yet bound to its base."""

    identity: str
    base: BaseCatalogue
    tables: tuple[TablePlacement, ...]


@dataclass(frozen=True, slots=True)
class Placement:
    """One table of a bound placement catalogue: its base entry and its verified locations."""

    catalog_sha256: str
    """The placement catalogue's identity (the pinned version)."""
    entry: TableEntry
    """The table's entry in the base catalogue, as the lakehouse parsed it."""
    locations: tuple[Location, ...]
    """Its locations in the catalogue's order: the canonical one first, then by provider."""
    content_sha256: str | None = None
    """The table's canonical content hash as the catalogue records it, or ``None``."""

    @property
    def dataset_id(self) -> str:
        return self.entry.definition.dataset_id

    @property
    def canonical(self) -> Location:
        """The table's one canonical location."""
        return next(item for item in self.locations if item.role == "canonical")

    def named(self, provider_id: str) -> Location | None:
        """The table's location at ``provider_id``, or ``None`` when it lists none there."""
        return next((item for item in self.locations if item.provider_id == provider_id), None)


@dataclass(frozen=True, slots=True)
class PlacementCatalogue:
    """A placement catalogue bound to its base: every table's entry and verified locations."""

    identity: str
    base: BaseCatalogue
    placements: tuple[Placement, ...]
    """One per table of the base, in dataset order."""

    def placement(self, dataset_id: str) -> Placement | None:
        """The placement of ``dataset_id``, or ``None`` when the base holds no such table."""
        return next((item for item in self.placements if item.dataset_id == dataset_id), None)


def key(identity: str) -> str:
    """Return the archive and cache key of the placement catalogue ``identity``."""
    return f"{PREFIX}/{_sha256(identity, 'A placement catalogue identity')}.json"


def identity_of(payload: bytes) -> str:
    """Return the identity of a placement catalogue's bytes: their SHA-256."""
    return hashlib.sha256(payload).hexdigest()


def encode(base: BaseCatalogue, tables: Iterable[TablePlacement]) -> bytes:
    """Return the canonical bytes of the placement catalogue of ``tables`` over ``base``.

    Pure and deterministic: the same base and the same locations give the same bytes, and so
    the same identity, whatever order they are given in. Tables are written in dataset order,
    each table's locations with the canonical one first and then by provider, as the
    lakehouse's canonical JSON. Each table at most once, and at least one. The result is
    checked as :func:`read_manifest` checks what it reads; binding it to its base is
    :func:`bind`'s.
    """
    if not isinstance(base, BaseCatalogue):
        raise PlacementError("The base is a BaseCatalogue.")
    items = list(tables)
    if not items or not all(isinstance(item, TablePlacement) for item in items):
        raise PlacementError("A placement catalogue places one table or more (TablePlacement).")
    names = [item.dataset_id for item in items]
    if len(set(names)) != len(names):
        raise PlacementError("A placement catalogue places each table once.")
    value = {
        "schema_version": SCHEMA_VERSION,
        "base": base.describe(),
        "tables": [item.describe() for item in sorted(items, key=lambda item: item.dataset_id)],
    }
    payload = canonical(value)
    read_manifest(payload, identity_of(payload))
    return payload


def _mapping(value: object, keys: frozenset[str], what: str) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != keys:
        names = ", ".join(sorted(keys))
        raise PlacementError(f"{what} has exactly the keys {names}; any other key is refused.")
    return cast(dict[str, Any], value)


def _receipt(value: object, where: str) -> Receipt:
    if not isinstance(value, dict):
        raise PlacementError(f"The receipt of {where} is an object.")
    verified = [name for name in VERIFIED if name in value]
    if len(verified) != 1 or set(value) != {verified[0], "reference"}:
        raise PlacementError(
            f"The receipt of {where} has exactly a reference and one of "
            f"{', '.join(VERIFIED)}; any other key is refused."
        )
    name = cast(Verified, verified[0])
    _sha256(value[name], f"The receipt {name} of {where}")
    _sha256(value["reference"], f"The receipt reference of {where}")
    return Receipt(name, value[name], value["reference"])


def _location(value: object, where: str) -> Location:
    item = _mapping(value, _LOCATION_KEYS, where.capitalize())
    for field in ("provider_id", "engine", "format"):
        logical_name(item[field], f"The {field} of {where}")
    if item["role"] not in ROLES:
        raise PlacementError(f"The role of {where} is one of {', '.join(ROLES)}.")
    receipt = _receipt(item["receipt"], where)
    try:
        return Location(item["provider_id"], item["engine"], item["format"], item["role"], receipt)
    except PlacementError as error:
        raise PlacementError(f"{where.capitalize()}: {error}") from None


def read_manifest(raw: bytes, identity: str) -> PlacementManifest:
    """Read and check a placement catalogue on its own, before its base is resolved.

    Checked, in order: the identity is a full SHA-256; the bytes are within
    :data:`MAX_MANIFEST_BYTES` and hash to the identity; they are the lakehouse's canonical JSON
    of an object with exactly ``schema_version`` (4), ``base`` and ``tables``; the base names a
    namespace and a full SHA-256; every table and location has exactly its keys, valid logical
    names, one canonical location, a ``content_sha256`` that is ``null`` or a full SHA-256, and
    receipts for its own Parquet bytes or content (a content receipt only on a serving location
    whose format is not Parquet, and only when the table records its content hash); tables are
    in dataset order and each table's locations in the canonical order, each provider once.
    """
    _sha256(identity, "A placement catalogue identity")
    if not isinstance(raw, bytes):
        raise PlacementError("A placement catalogue is read from bytes.")
    if len(raw) > MAX_MANIFEST_BYTES:
        raise PlacementError(
            f"The placement catalogue is over the {MAX_MANIFEST_BYTES}-byte manifest limit."
        )
    if identity_of(raw) != identity:
        raise PlacementError(
            "The placement catalogue's bytes do not hash to its identity; no other version is "
            "tried."
        )
    try:
        value = json.loads(raw)
    except ValueError:
        raise PlacementError("The placement catalogue is not JSON.") from None
    manifest = _mapping(value, _MANIFEST_KEYS, "A placement catalogue")
    if type(manifest["schema_version"]) is not int or manifest["schema_version"] != SCHEMA_VERSION:
        raise PlacementError(f"A placement catalogue has schema_version {SCHEMA_VERSION}.")
    try:
        encoded = canonical(manifest)
    except ValueError:
        raise PlacementError("The placement catalogue holds a value JSON cannot encode.") from None
    if encoded != raw:
        raise PlacementError("The placement catalogue is not in canonical JSON form.")
    base_value = _mapping(manifest["base"], _BASE_KEYS, "The base catalogue")
    if base_value["namespace"] not in BASE_NAMESPACES:
        raise PlacementError(f"The base catalogue is in {' or '.join(BASE_NAMESPACES)}.")
    _sha256(base_value["catalog_sha256"], "The base catalogue's catalog_sha256")
    base = BaseCatalogue(base_value["namespace"], base_value["catalog_sha256"])
    tables_value = manifest["tables"]
    if not isinstance(tables_value, list) or not tables_value:
        raise PlacementError("A placement catalogue places one table or more.")
    tables: list[TablePlacement] = []
    for number, table_value in enumerate(tables_value, 1):
        where = f"table {number}"
        table = _mapping(table_value, _TABLE_KEYS, where.capitalize())
        dataset = table["dataset_id"]
        if not isinstance(dataset, str) or DATASET_ID.fullmatch(dataset) is None:
            raise PlacementError(f"The dataset_id of {where} is '<source>.<table>'.")
        _sha256(table["parquet_sha256"], f"The parquet_sha256 of {dataset}")
        content = table["content_sha256"]
        if content is not None:
            _sha256(content, f"The content_sha256 of {dataset}")
        raw_locations = table["locations"]
        if not isinstance(raw_locations, list) or not 1 <= len(raw_locations) <= MAX_LOCATIONS:
            raise PlacementError(f"{dataset} lists between 1 and {MAX_LOCATIONS} locations.")
        locations = tuple(
            _location(item, f"location {index} of {dataset}")
            for index, item in enumerate(raw_locations, 1)
        )
        tables.append(TablePlacement(dataset, table["parquet_sha256"], locations, content))
        ordered = sorted(locations, key=_order)
        if list(locations) != ordered:
            raise PlacementError(
                f"The locations of {dataset} are in the canonical order: the canonical one, "
                "then by provider."
            )
    names = [table.dataset_id for table in tables]
    if names != sorted(set(names)):
        raise PlacementError("Tables are listed once each, in dataset order.")
    return PlacementManifest(identity, base, tuple(tables))


def bind(manifest: PlacementManifest, entries: Sequence[TableEntry]) -> PlacementCatalogue:
    """Bind a checked placement catalogue to its base's parsed entries.

    ``entries`` are the base catalogue's tables, as the lakehouse's ``parse_manifest`` returned
    them for ``manifest.base`` (the caller checks the namespace). Refused: a table the base does
    not hold, a table of the base that is not placed, and a Parquet SHA-256 that disagrees with
    the base's (another version is never substituted). Every receipt was checked against its
    table when the manifest was read (:class:`TablePlacement`); a table's ``content_sha256`` is
    the placement catalogue's own record, which neither base version holds, and
    :meth:`DataClient.verify_placements <data_platform_access.client.DataClient.
    verify_placements>` proves it against the canonical Parquet.
    """
    if not isinstance(manifest, PlacementManifest):
        raise PlacementError("Bind a PlacementManifest.")
    by_id: dict[str, TableEntry] = {}
    generic = manifest.base.schema_version == 2
    for entry in entries:
        if not isinstance(entry, TableEntry) or entry.catalog_sha256 != (
            manifest.base.catalog_sha256
        ):
            raise PlacementError("The base entries are the base catalogue's own TableEntry.")
        if (entry.generic_details is not None) != generic:
            raise PlacementError(
                f"The base catalogue is not a catalogue of {manifest.base.namespace}: it is in "
                "the wrong version namespace."
            )
        by_id[entry.definition.dataset_id] = entry
    placed = {table.dataset_id for table in manifest.tables}
    if placed - set(by_id):
        raise PlacementError(
            f"The placement catalogue places {len(placed - set(by_id))} table(s) its base "
            "catalogue does not hold."
        )
    if set(by_id) - placed:
        missing = sorted(set(by_id) - placed)[0]
        raise PlacementError(f"The placement catalogue does not place {missing} of its base.")
    placements: list[Placement] = []
    for table in manifest.tables:
        entry = by_id[table.dataset_id]
        if table.parquet_sha256 != entry.parquet_sha256:
            raise PlacementError(
                f"{table.dataset_id} is placed with other Parquet bytes than its base catalogue "
                "pins: the placement disagrees with its base, and no other version is tried."
            )
        locations = tuple(sorted(table.locations, key=_order))
        placements.append(Placement(manifest.identity, entry, locations, table.content_sha256))
    return PlacementCatalogue(manifest.identity, manifest.base, tuple(placements))


def parse(
    raw: bytes, identity: str, base: Callable[[BaseCatalogue], Sequence[TableEntry]]
) -> PlacementCatalogue:
    """Read a placement catalogue, resolve its base with ``base`` and bind them.

    :func:`read_manifest`, then ``base(manifest.base)`` (the base's entries, resolved and
    parsed by the caller), then :func:`bind`.
    """
    manifest = read_manifest(raw, identity)
    return bind(manifest, base(manifest.base))
