"""The data client: discover curated tables, and load pinned versions verified, as Arrow.

:class:`DataClient` reads the lakehouse's curated research archive: content-addressed
catalogues (``catalog/v1/<sha256>.json`` for the frozen v1 models, ``catalog/v2/<sha256>.json``
for generic Silver tables, ``catalog/v3/<sha256>.json`` for partitioned tables) and the Parquet
tables and shards they pin (``parquet/v1/<sha256>.parquet``).

* **Discovery** (:meth:`~DataClient.list`, :meth:`~DataClient.search`,
  :meth:`~DataClient.versions`) goes through the lakehouse's ``DataCatalog`` and
  ``PartitionCatalog``, built over the verified cache and never given a store: under
  ``canonical`` with an archive, every catalogue the archive lists is first verified into the
  cache. A :class:`DatasetVersion` is one table at one catalogue version. There is no "latest":
  :meth:`~DataClient.versions` lists them all, in the order of their catalogue identities,
  never by date.
* **Retrieval** (:meth:`~DataClient.load`, :meth:`~DataClient.stream`,
  :meth:`~DataClient.resolve_contract`) needs the version: the catalogue's full SHA-256, which
  fixes the table's Parquet SHA-256 and size. A version that is not a full lowercase SHA-256,
  or a catalogue that does not hold the table, fails; another version is never tried. In an
  article contract, a Parquet pin that disagrees with its catalogue fails.
* **Partitions** (:meth:`Tables.partitions`, as ``client.tables``) of a partitioned table need
  its version and its partition set's full SHA-256 as well; only the selected partitions'
  shards are read, each verified, and they are returned as one Arrow table.

The rules, for every call:

* **One policy per call**, the client's unless the call names one. ``offline`` reads the
  verified cache only: no archive object is ever constructed, and a miss is
  :class:`~data_platform_access.errors.NotInCache`. ``canonical`` reads the cache, then exactly
  one location, the :class:`ArchiveLocation` the client was given (a local archive directory,
  or the R2 archive through data-platform-connectors' ``curated-read`` role), opened only when
  a read misses the cache or a discovery lists the archive, at most once per call. Without an
  archive, a miss is ``NotInCache``. ``local`` reads exactly as ``canonical``; it differs only
  where a federated query runs (A10b, ``client.analytics``, :mod:`~data_platform_access.
  analytics`). Every other policy raises :class:`~data_platform_access.errors.
  PolicyNotSupported`, never lowered. Nothing switches to another location after a failure.
* **Every read is verified.** Catalogues and tables go through A1's
  :class:`~data_platform_access.cache.Cache`: re-hashed on every read, fetched with their
  declared length checked against the pin and their bytes against the SHA-256 before they are
  linked into place. The bytes a result is built from are read once more into memory and
  hashed again, so what is parsed is what was verified. A corrupt cache entry fails closed: it
  is not deleted, fetched again or replaced; only ``cache.invalidate`` removes it.
* **Limits before any fetch**: a table's size, from its catalogue entry (``TableEntry.size_bytes``),
  against the cache's limits and budget, the tables of an article contract together, and the
  selected shards of a partitioned table together.
* **Least privilege.** Each archive read records in its metadata whether the credential was
  the ``curated-read`` role's own read-only pair (``least_privilege`` true) or the publisher
  pair the role falls back to (false). With ``require_least_privilege`` (or
  ``DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE=1``), a broader credential is refused before any
  request. Legacy ``AWS_*`` credentials and legacy location settings are never used.
* **Evidence.** Every result is a :class:`~data_platform_access.result.Retrieved` with
  :class:`~data_platform_access.result.RetrievalMetadata`: transport ``cache`` or ``archive``,
  ``from_cache``, ``verified`` true, the catalogue and Parquet SHA-256s, the size, the policy,
  the provider (``local`` for the cache and a local archive, ``cloudflare-r2`` for R2) and the
  role ``canonical``.

**Placement catalogues** (A7): ``load`` and ``stream`` also take as ``version`` the identity of
a placement catalogue (version 4, :mod:`~data_platform_access.placements`), which lists the
verified locations of every table of a v1 or v2 base catalogue. Such a version is recognised in
the verified cache (``catalog/v4/<sha256>.json``) or, by a client with a router, in the archive
under ``canonical``, ``preferred`` and ``remote``: one read of ``catalog/v4/<sha256>.json``, and
an archive that holds no such object means a v1 or v2 version, read as before from the same
archive, opened once. The placement catalogue and its base are read from the cache, then the
archive, verified and bound (:func:`~data_platform_access.placements.parse`); the table is read
from the cache, then from the location the :class:`~data_platform_access.router.Router` chooses
under the policy, through a target resolved from local settings
(:mod:`~data_platform_access.targets`), and verified into the cache by its Parquet SHA-256. Its
metadata names that location's provider and role, with the transport ``archive``. Every other
call, and every v1 or v2 version, reads exactly as before.

**Content hashes** (A7b): a placement catalogue records each table's canonical content hash
(``content_sha256``, :mod:`~data_platform_access.content`). :meth:`~DataClient.
verify_placements` proves a pinned placement catalogue's hashes before research pins it: it
reads each table's canonical Parquet under the call's policy (the cache, then the table's one
canonical location, nothing else) and compares the hash of its rows with the recorded one,
failing on the first mismatch. It is never run implicitly.

**Serving copies read as rows** (A7b): when ``load`` or ``stream`` reaches, through the router,
a serving location whose receipt verified the table's ``content_sha256`` (a copy in another
engine; only ``preferred`` and ``remote`` reach one), the table is not fetched into the cache.
The location's limits are checked against the policy and the cache's Parquet limit first; then
its target is opened (:meth:`Targets.open <data_platform_access.targets.Targets.open>`), the
reader registered for its engine and format must be a :class:`~data_platform_access.serving.
RowReader`, and :func:`~data_platform_access.serving.read_serving` reads the whole table,
verifies its rows against the content hash, and only then applies the call's columns and
filters. Rows that do not verify are :class:`~data_platform_access.errors.VerificationFailed`
and an error of the reader a :class:`~data_platform_access.errors.ResolutionError`, so
``preferred`` moves on as after bytes that do not verify, and ``remote`` does not. The metadata
is schema version 2 (``content_sha256``, role ``serving``, transport ``archive``, not from the
cache). Locations with a Parquet receipt are read as bytes, as before.

Errors are :class:`~data_platform_access.errors.AccessError`s naming the policy and the
locations tried; one that wraps the lakehouse's, connectors' or a store's error keeps it as
``__cause__`` and names only its type, so no credential, signed URL or query string reaches a
message. A bad argument (a column list, a filter, an output name) raises :class:`TypeError` or
:class:`ValueError` before anything is read.
"""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, Literal

from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.roles import StorageRole, resolve_object_store
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.storage.store import BlobStore
from data_platform_lakehouse.archive import registry
from data_platform_lakehouse.archive.catalogue import (
    CATALOG_PREFIX,
    DATASET_ID,
    GENERIC_CATALOG_PREFIX,
    MAX_CATALOGUES,
    DataCatalog,
    TableEntry,
    parse_manifest,
)
from data_platform_lakehouse.archive.partitioned import (
    PARTITION_PREFIX,
    PartitionCatalog,
    PartitionedEntry,
    Shard,
    parse_partitioned,
)
from data_platform_lakehouse.archive.registry import RegistryError

from data_platform_access import content, outputs, placements, serving
from data_platform_access.cache import Cache, CacheConfig, CachedEntry, EntryKind, Fetcher
from data_platform_access.contracts.article import read_contract
from data_platform_access.contracts.article import resolve_contract as resolve_article
from data_platform_access.errors import (
    AccessError,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
    shown,
)
from data_platform_access.outputs import Filter, Output, SelectionError
from data_platform_access.placements import (
    BaseCatalogue,
    Location,
    Placement,
    PlacementCatalogue,
    PlacementError,
)
from data_platform_access.policy import (
    CANONICAL_READS,
    DEFAULT_POLICY,
    ROUTED_POLICIES,
    Policy,
    parse_policy,
    require_supported,
)
from data_platform_access.raw import RawFiles, RawTransportFactory
from data_platform_access.relational import Relational
from data_platform_access.result import RetrievalMetadata, Retrieved, Role
from data_platform_access.router import Request, Router
from data_platform_access.targets import (
    TARGETS_VARIABLE,
    ArtifactReader,
    TargetError,
    TargetRefused,
    Targets,
    TargetSetting,
)

if TYPE_CHECKING:
    # A10b federated queries: the type of DataClient.analytics, whose module imports this
    # one.
    from data_platform_access.analytics import Analytics

    # A9 document reads: the type of DataClient.documents, whose module imports this one.
    from data_platform_access.documents import Documents

POLICY_VARIABLE = "DATA_PLATFORM_POLICY"
"""The client's policy: ``offline``, ``canonical`` (the default) or ``local``."""
ARCHIVE_VARIABLE = "DATA_PLATFORM_ARCHIVE"
"""The curated archive: ``local`` (with :data:`ARCHIVE_ROOT_VARIABLE`) or ``r2``; unset, none."""
ARCHIVE_ROOT_VARIABLE = "DATA_PLATFORM_ARCHIVE_ROOT"
"""The directory of a local archive."""
LEAST_PRIVILEGE_VARIABLE = "DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE"
"""``1`` (or ``true``) refuses an archive credential broader than the read-only one."""
LOCAL_PROVIDER = "local"
"""The provider of a cache hit and of a local archive: this machine's file system."""
ARCHIVE_ROLE = StorageRole.CURATED_READ
"""The connectors role the R2 archive is read with."""
ROLE: Role = "canonical"
"""What every location this client reads holds: the accepted canonical copy."""

ArchiveKind = Literal["local", "r2"]
"""Where the curated archive is: a local directory, or Cloudflare R2."""

_SHA256 = re.compile(r"[0-9a-f]{64}")
_DISCOVERY_FILTERS = ("layer", "source", "column")
_CATALOGUES = (
    (EntryKind.CATALOGUE_V1, CATALOG_PREFIX),
    (EntryKind.CATALOGUE_V2, GENERIC_CATALOG_PREFIX),
    (EntryKind.CATALOGUE_V3, PARTITION_PREFIX),
)
_PROBED = (Policy.CANONICAL, Policy.LOCAL, Policy.PREFERRED, Policy.REMOTE)
"""The policies under which a client with a router looks for a placement catalogue in the
archive."""
_CACHE_ONLY = Router(Targets({}))
"""Routes the reads that need no location (a cache hit, offline) for a client without a router."""
_VERIFYING = frozenset({Policy.OFFLINE, *CANONICAL_READS})
"""The policies of :meth:`DataClient.verify_placements`: the cache, then one canonical location.
``local`` reads exactly as ``canonical`` (:data:`~data_platform_access.policy.CANONICAL_READS`),
so it proves the same canonical Parquet."""


@dataclass(frozen=True, slots=True)
class _Rows:
    """What a read that reaches a serving copy of rows applies to them, after verification."""

    columns: tuple[str, ...] = ()
    filters: tuple[Filter, ...] = ()


@dataclass(frozen=True, slots=True)
class _PlacedRead:
    """One placed table read: its Parquet artifact verified into the cache, or verified rows."""

    entry: TableEntry
    metadata: RetrievalMetadata
    cached: CachedEntry | None = None
    """The verified Parquet artifact in the cache; ``None`` when rows were read."""
    rows: Any = None
    """The verified rows of a serving copy, as Arrow, with the columns and filters applied."""


@contextmanager
def _target_errors(
    location: Location, policy: Policy, locations: tuple[str, ...]
) -> Iterator[None]:
    """Report a location's target that is refused or unusable; nothing was requested."""
    try:
        yield
    except TargetRefused as error:
        raise PolicyRefused(
            f"{location.label.capitalize()} is refused: {error} Nothing was requested.",
            policy=policy,
            locations=locations,
        ) from error
    except TargetError as error:
        raise ResolutionError(
            f"{location.label.capitalize()} has no usable target on this machine: {error} "
            "Nothing was requested.",
            policy=policy,
            locations=locations,
            cause=error,
        ) from error


@dataclass(frozen=True, slots=True)
class ArchiveLocation:
    """The one curated archive a ``canonical`` read may open, on a cache miss.

    Make one with :meth:`local` or :meth:`r2`. Nothing is opened, read or resolved when it is
    made: a local archive's directory is checked, and the R2 role's settings are resolved, only
    when a call first needs the archive.
    """

    kind: ArchiveKind
    directory: Path | None = None
    """The local archive's directory (``local`` only)."""
    settings: Mapping[str, str] | None = field(default=None, repr=False, compare=False)
    """The settings the ``curated-read`` role is resolved from (``r2`` only); ``None`` reads the
    process environment when the archive is opened."""
    settings_root: Path | None = None
    """A directory of settings files for the role (``r2`` only), as connectors reads them."""
    bucket: str | None = None
    """A bucket that overrides the role's setting (``r2`` only)."""
    endpoint: str | None = field(default=None, repr=False)
    """An endpoint that overrides the role's setting (``r2`` only); never shown."""

    def __post_init__(self) -> None:
        if self.kind == "local":
            if not isinstance(self.directory, Path):
                raise TypeError("A local archive is a directory, given as a pathlib.Path.")
            others = (self.settings, self.settings_root, self.bucket, self.endpoint)
            if any(value is not None for value in others):
                raise ValueError("A local archive takes no R2 settings.")
        elif self.kind == "r2":
            if self.directory is not None:
                raise ValueError(
                    "The R2 archive is located by its role's settings, not a directory."
                )
            if self.settings is not None and not isinstance(self.settings, Mapping):
                raise TypeError("settings is a mapping of setting names to values.")
            if self.settings_root is not None and not isinstance(self.settings_root, Path):
                raise TypeError("settings_root is a pathlib.Path.")
            for name in ("bucket", "endpoint"):
                value = getattr(self, name)
                if value is not None and (not isinstance(value, str) or not value.strip()):
                    raise ValueError(f"{name} is a nonempty string or None.")
        else:
            raise ValueError("An archive is local or r2.")

    @classmethod
    def local(cls, directory: Path | str) -> ArchiveLocation:
        """Select a local archive directory, as the lakehouse's ``LocalBlobStore`` writes it.

        The directory must exist when it is read; a read never creates it.
        """
        if not isinstance(directory, Path | str):
            raise TypeError("A local archive is a directory path.")
        return cls("local", directory=Path(directory).expanduser())

    @classmethod
    def r2(
        cls,
        *,
        settings: Mapping[str, str] | None = None,
        settings_root: Path | None = None,
        bucket: str | None = None,
        endpoint: str | None = None,
    ) -> ArchiveLocation:
        """Select the R2 archive, read with data-platform-connectors' ``curated-read`` role.

        The role is resolved from ``settings`` (the process environment when ``None``) and
        ``settings_root``, as ``resolve_object_store`` does, when the archive is first needed:
        ``DPL_CURATED_BUCKET``, ``DPL_CURATED_ENDPOINT`` (or ``R2_ACCOUNT_ID``) and the
        read-only pair ``DPL_CURATED_READ_ACCESS_KEY_ID`` and
        ``DPL_CURATED_READ_SECRET_ACCESS_KEY``, or failing that the publisher pair, which is
        not least privilege. Legacy settings (``DPL_S3_*``, ``AWS_*``) are never used.
        ``bucket`` and ``endpoint`` override the settings.
        """
        return cls(
            "r2", settings=settings, settings_root=settings_root, bucket=bucket, endpoint=endpoint
        )

    @property
    def label(self) -> str:
        """How errors name the archive; it holds no setting value."""
        if self.kind == "local":
            return f"archive {self.directory}"
        return f"archive ({ARCHIVE_ROLE.value} role)"


@dataclass(frozen=True, slots=True)
class DatasetVersion:
    """One table at one catalogue version: what discovery shows, and what ``load`` needs.

    ``version`` is the catalogue's SHA-256, which fixes the table's bytes (``artifact_sha256``)
    and size. :meth:`describe` is the lakehouse's ``TableEntry.describe()`` record.

    A partitioned table (catalogue v3) is read with :meth:`Tables.partitions`, not ``load``:
    its ``partition_set`` is set, ``artifact_sha256`` is that partition set's SHA-256 (the
    identity of its shard inventory), ``size_bytes`` the size of all its shards, and
    :meth:`describe` the lakehouse's ``PartitionedEntry.describe()`` record.
    """

    dataset_id: str
    version: str
    """The catalogue's SHA-256: the value ``load`` (or ``tables.partitions``) takes as
    ``version``."""
    artifact_sha256: str
    """The SHA-256 of the table's Parquet file, fixed by the version; for a partitioned table,
    of its partition set."""
    size_bytes: int
    rows: int
    layer: str
    description: str
    columns: tuple[str, ...]
    sources: tuple[str, ...]
    """The registry datasets the table was curated from."""
    entry: TableEntry = field(repr=False, compare=False)
    """The lakehouse's catalogue entry (for a partitioned table, the entry it was cut from)."""
    partition_set: str | None = None
    """For a partitioned table, its partition set's SHA-256: the value ``tables.partitions``
    takes as ``partition_set``; ``None`` for a whole table."""
    partition_column: str | None = None
    """For a partitioned table, the integer column its partitions are values of."""
    partition_values: tuple[int, ...] = ()
    """For a partitioned table, every partition value, in ascending order."""
    partitioned: PartitionedEntry | None = field(default=None, repr=False, compare=False)
    """For a partitioned table, the lakehouse's partitioned catalogue entry."""

    @classmethod
    def from_entry(cls, entry: TableEntry) -> DatasetVersion:
        """Describe one entry of a parsed catalogue."""
        definition = entry.definition
        return cls(
            dataset_id=definition.dataset_id,
            version=entry.catalog_sha256,
            artifact_sha256=entry.parquet_sha256,
            size_bytes=entry.size_bytes,
            rows=entry.rows,
            layer=definition.layer,
            description=definition.description,
            columns=tuple(name for name, _ in definition.columns),
            sources=tuple(definition.sources),
            entry=entry,
        )

    @classmethod
    def from_partitioned(cls, entry: PartitionedEntry) -> DatasetVersion:
        """Describe one entry of a parsed partitioned catalogue (version 3)."""
        whole = cls.from_entry(entry.source)
        return cls(
            dataset_id=whole.dataset_id,
            version=whole.version,
            artifact_sha256=entry.partition_set_sha256,
            size_bytes=sum(shard.size_bytes for shard in entry.shards),
            rows=whole.rows,
            layer=whole.layer,
            description=whole.description,
            columns=whole.columns,
            sources=whole.sources,
            entry=entry.source,
            partition_set=entry.partition_set_sha256,
            partition_column=entry.partition_column,
            partition_values=tuple(sorted({shard.value for shard in entry.shards})),
            partitioned=entry,
        )

    def describe(self) -> dict[str, object]:
        """Return the lakehouse's discovery record of the table, as JSON-ready data."""
        if self.partitioned is not None:
            return self.partitioned.describe()
        return self.entry.describe()


def _setting(environ: Mapping[str, str], name: str) -> str | None:
    """Return a setting, with empty values counting as unset (as in data-platform-core)."""
    value = environ.get(name, "").strip()
    return value or None


def _flag(environ: Mapping[str, str], name: str) -> bool:
    value = _setting(environ, name)
    if value is None or value.lower() in ("0", "false"):
        return False
    if value.lower() in ("1", "true"):
        return True
    raise ConfigurationError(f"{name} is 1 (or true) or 0 (or false).", invalid=(name,))


def _archive_from_env(
    settings: Mapping[str, str], environ: Mapping[str, str] | None
) -> ArchiveLocation | None:
    kind = _setting(settings, ARCHIVE_VARIABLE)
    root = _setting(settings, ARCHIVE_ROOT_VARIABLE)
    if kind is None:
        if root is not None:
            raise ConfigurationError(
                f"{ARCHIVE_ROOT_VARIABLE} names a local archive, but {ARCHIVE_VARIABLE} selects "
                "none.",
                missing=(ARCHIVE_VARIABLE,),
            )
        return None
    if kind == "local":
        if root is None:
            raise ConfigurationError(
                "A local archive needs its directory.", missing=(ARCHIVE_ROOT_VARIABLE,)
            )
        return ArchiveLocation.local(root)
    if kind == "r2":
        if root is not None:
            raise ConfigurationError(
                f"{ARCHIVE_ROOT_VARIABLE} is only for a local archive.",
                invalid=(ARCHIVE_ROOT_VARIABLE,),
            )
        return ArchiveLocation.r2(settings=environ)
    raise ConfigurationError(f"{ARCHIVE_VARIABLE} is local or r2.", invalid=(ARCHIVE_VARIABLE,))


def _names(error: ConfigurationError) -> str:
    """The setting names a configuration error lists; never their values."""
    parts = []
    if error.missing:
        parts.append("missing " + ", ".join(error.missing))
    if error.invalid:
        parts.append("invalid " + ", ".join(error.invalid))
    return "; ".join(parts) or "its settings are incomplete"


def _open_archive(
    location: ArchiveLocation,
    *,
    policy: Policy,
    require_least_privilege: bool,
    locations: tuple[str, ...],
) -> tuple[BlobStore, str, bool | None]:
    """Construct the archive's store; return it, its provider and its least privilege."""
    if location.kind == "local":
        assert location.directory is not None
        if not location.directory.is_dir():
            raise ResolutionError(
                f"The local archive {location.directory} is not an existing directory, and a "
                "read never creates one; nothing was read.",
                policy=policy,
                locations=locations,
            )
        return LocalBlobStore(location.directory), LOCAL_PROVIDER, None
    environ = os.environ if location.settings is None else location.settings
    try:
        settings = resolve_object_store(
            ARCHIVE_ROLE,
            environ=environ,
            root=location.settings_root,
            bucket=location.bucket,
            endpoint=location.endpoint,
            allow_legacy_credentials=False,
            allow_legacy_locations=False,
        )
    except ConfigurationError as error:
        raise ResolutionError(
            f"The {ARCHIVE_ROLE.value} role of the curated archive is not usable "
            f"({_names(error)}); nothing was requested.",
            policy=policy,
            locations=locations,
            cause=error,
        ) from error
    if require_least_privilege and not settings.least_privilege:
        raise PolicyRefused(
            f"The curated archive would be read with {settings.credential_names[0]} and its "
            f"pair, broader than the {ARCHIVE_ROLE.value} role's read-only pair, and least "
            "privilege is required; nothing was requested.",
            policy=policy,
            locations=locations,
        )
    try:
        store = settings.open()
    except Exception as error:
        raise ResolutionError(
            f"The client of the curated archive could not be built ({type(error).__name__}); "
            "nothing was requested.",
            policy=policy,
            locations=locations,
            cause=error,
        ) from error
    return store, settings.provider, settings.least_privilege


@contextmanager
def _reader(store: BlobStore, key: str) -> Iterator[tuple[int, BinaryIO]]:
    """Open one archive object: its declared length and a stream the caller reads, bounded.

    The R2 store makes one GET (``S3BlobStore.open_reader``, which issues no HEAD or listing);
    a local archive opens the regular file below its root.
    """
    if isinstance(store, S3BlobStore):
        with store.open_reader(key) as (length, stream):
            yield length, stream
        return
    if isinstance(store, LocalBlobStore):
        path = store.root / key
        if not path.resolve().is_relative_to(store.root):
            raise ValueError("The archive key resolves outside the archive directory.")
        if path.is_symlink() or not path.is_file():
            raise FileNotFoundError("The archive holds no regular file under this key.")
        with path.open("rb") as stream:
            yield os.fstat(stream.fileno()).st_size, stream
        return
    raise TypeError(f"Unsupported archive store {type(store).__name__}.")


class _Session:
    """One call's reads: the verified cache, then the archive, opened at most once.

    A ``routed`` session reads a placement catalogue and its base under the router's policies
    (A7): the archive under ``canonical``, ``local``, ``preferred`` and ``remote``, the cache
    alone under ``offline``. ``local`` reads exactly as ``canonical``.
    """

    def __init__(
        self, client: DataClient, policy: Policy, *, routed: bool = False, pending: bool = False
    ) -> None:
        self.cache = client.cache
        self.policy = policy
        reads_archive = policy in CANONICAL_READS or (routed and policy is not Policy.OFFLINE)
        self.location = client.archive if reads_archive else None
        """The archive this call may open; ``None`` under ``offline`` or without one."""
        self.routed = routed
        self.pending = pending
        """Whether the archive is still to be asked if the version is a placement catalogue."""
        self._require = client.require_least_privilege
        self._store: BlobStore | None = None
        self.provider_id = LOCAL_PROVIDER
        self.least_privilege: bool | None = None

    def adopt(self, other: _Session) -> None:
        """Take over the archive store ``other``, of the same call, opened: one per call."""
        if other._store is not None and self.location is not None:
            self._store = other._store
            self.provider_id = other.provider_id
            self.least_privilege = other.least_privilege

    def locations(self, kind: EntryKind) -> tuple[str, ...]:
        cache = self.cache.location(kind)
        return (cache,) if self.location is None else (cache, self.location.label)

    def store(self, kind: EntryKind) -> BlobStore:
        """The archive's store, constructed on first use."""
        if self._store is None:
            assert self.location is not None  # only a session with an archive opens one
            self._store, self.provider_id, self.least_privilege = _open_archive(
                self.location,
                policy=self.policy,
                require_least_privilege=self._require,
                locations=self.locations(kind),
            )
        return self._store

    @contextmanager
    def _open(self, kind: EntryKind, sha256: str) -> Iterator[tuple[int, BinaryIO]]:
        store = self.store(kind)
        try:
            with _reader(store, kind.key(sha256)) as (length, stream):
                yield length, stream
        except Exception as error:
            # The S3 adapter reports any error raised while its stream is open as its own
            # StorageError, the cache's verification of the bytes among them: that error, an
            # AccessError the cache raised, is raised as it was.
            context = error.__context__
            if isinstance(context, AccessError) and not isinstance(error, AccessError):
                raise context from None
            raise

    def resolve(self, kind: EntryKind, sha256: str, size_bytes: int | None) -> CachedEntry:
        """The verified entry: from the cache, or under ``canonical`` from the archive."""
        fetcher = None
        if self.location is not None:
            fetcher = Fetcher(self.location.label, lambda: self._open(kind, sha256))
        resolve = self.cache.resolve_routed if self.routed else self.cache.resolve
        return resolve(kind, sha256, size_bytes, policy=self.policy, fetcher=fetcher)


def _verified_bytes(
    session: _Session, kind: EntryKind, path: Path, sha256: str, size_bytes: int | None
) -> bytes:
    """Read a verified entry into memory and hash it again: what is parsed is what was verified."""
    limit = size_bytes if size_bytes is not None else session.cache.config.max_manifest_bytes
    kept = "It is left in place; only Cache.invalidate removes it."
    try:
        with path.open("rb") as stream:
            payload = stream.read(limit + 1)
    except OSError as error:
        raise VerificationFailed(
            f"The cached {kind.value} entry {sha256} could not be read again "
            f"({type(error).__name__}).",
            policy=session.policy,
            locations=(session.cache.location(kind),),
            cause=error,
        ) from error
    if (
        len(payload) > limit
        or (size_bytes is not None and len(payload) != size_bytes)
        or hashlib.sha256(payload).hexdigest() != sha256
    ):
        raise VerificationFailed(
            f"The cached {kind.value} entry {sha256} changed after it was verified. {kept}",
            policy=session.policy,
            locations=(session.cache.location(kind),),
        )
    return payload


def _dataset(value: object, policy: Policy) -> str:
    if not isinstance(value, str) or DATASET_ID.fullmatch(value) is None:
        raise ResolutionError(
            f"A dataset is named by its ID, '<source>.<table>' in lowercase; got {shown(value)}.",
            policy=policy,
        )
    return value


def _version(value: object, policy: Policy) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise ResolutionError(
            "A version is the catalogue's full lowercase SHA-256 (64 hexadecimal digits), never "
            f"a name such as 'latest' or an abbreviation; got {shown(value)}.",
            policy=policy,
        )
    return value


def _partition_set(value: object, policy: Policy) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise ResolutionError(
            "A partition set is its full lowercase SHA-256 (64 hexadecimal digits), never a "
            f"name or an abbreviation; got {shown(value)}.",
            policy=policy,
        )
    return value


def _partition_values(values: object) -> tuple[int, ...]:
    """Return the selected partition values, each an integer named once, or raise."""
    if isinstance(values, str | bytes) or not isinstance(values, Sequence):
        raise TypeError("values is a sequence of partition values (integers), such as (2020,).")
    selected = tuple(values)
    if not all(type(value) is int for value in selected):
        raise TypeError("Every partition value is an integer (not a bool or a string).")
    if len(set(selected)) != len(selected):
        raise ValueError("A partition value is selected once.")
    return selected


def _check_provider(provider: object, policy: Policy) -> None:
    """Refuse a provider argument the call's policy does not take, before anything is read.

    ``remote`` names the one location it reads, by provider ID (a logical name), and only a
    placement catalogue's table has locations; no other policy names one.
    """
    if provider is None:
        return
    if policy is not Policy.REMOTE:
        raise ValueError(
            "A provider is named only under the remote policy, to read a placement catalogue's "
            "table from that one location."
        )
    try:
        placements.logical_name(provider, "The named provider")
    except PlacementError as error:
        raise ValueError(str(error)) from None


def _text_filter(value: object, name: str) -> str | None:
    if value is not None and (not isinstance(value, str) or not value):
        raise TypeError(f"{name} is a nonempty string or None.")
    return value


def _record(
    session: _Session,
    dataset_id: str,
    catalog_sha256: str,
    artifact_sha256: str,
    size_bytes: int,
    cached: CachedEntry,
) -> RetrievalMetadata:
    """The metadata of one verified artifact: a table, or one shard of a partitioned table."""
    from_cache = cached.from_cache
    return RetrievalMetadata(
        dataset_id=dataset_id,
        catalog_sha256=catalog_sha256,
        artifact_sha256=artifact_sha256,
        size_bytes=size_bytes,
        policy=session.policy,
        provider_id=LOCAL_PROVIDER if from_cache else session.provider_id,
        role=ROLE,
        transport="cache" if from_cache else "archive",
        from_cache=from_cache,
        verified=True,
        least_privilege=None if from_cache else session.least_privilege,
    )


def _check_budget(
    session: _Session,
    artifacts: Sequence[tuple[str, int]],
    *,
    whole: str,
    unit: str,
    fetches: bool | None = None,
) -> None:
    """Refuse, before any is fetched, an artifact over the limit or a batch over the budget.

    ``artifacts`` are ``(sha256, size_bytes)`` pairs; those already cached are not counted.
    ``whole`` names the batch in errors ("The contract") and ``unit`` its artifacts ("table").
    ``fetches`` says whether a miss may be fetched; by default, whether the session has an
    archive.
    """
    if not (session.location is not None if fetches is None else fetches):
        return
    cache = session.cache
    pending: dict[str, int] = {}
    for sha256, size in artifacts:
        path = cache.path(EntryKind.PARQUET, sha256)
        if not (path.exists() or path.is_symlink()):
            pending[sha256] = size
    locations = session.locations(EntryKind.PARQUET)
    limit = cache.config.max_artifact_bytes
    for sha256, size in pending.items():
        if size > limit:
            raise PolicyRefused(
                f"The parquet entry {sha256} is {size} bytes, over the cache's {limit}-byte "
                f"limit for parquet entries; no {unit} was fetched.",
                policy=session.policy,
                locations=locations,
            )
    budget = cache.config.max_total_bytes
    if budget is not None and pending:
        used = cache.usage().size_bytes
        needed = sum(pending.values())
        if used + needed > budget:
            raise PolicyRefused(
                f"{whole} needs {needed} bytes for {len(pending)} {unit}s, which would take "
                f"the cache from {used} to {used + needed} bytes, over its {budget}-byte "
                f"budget; no {unit} was fetched. Cache.invalidate frees space.",
                policy=session.policy,
                locations=locations,
            )


class DataClient:
    """Discovery and verified retrieval of curated tables, raw files and article contracts.

    ``cache`` is a :class:`~data_platform_access.cache.CacheConfig`, or a
    :class:`~data_platform_access.cache.Cache` to share. ``archive`` is the one location a
    ``canonical`` miss is read from (none by default: then a miss is ``NotInCache``), and
    ``raw_transport`` the one transport of :attr:`raw` (none by default). ``policy`` is the
    default of every call (``canonical`` unless given); a call may name another.
    ``require_least_privilege`` refuses an archive credential broader than the read-only one,
    before any request. ``router`` (none by default) reads the tables of placement catalogues
    from their locations (see :mod:`~data_platform_access.router`); without one, such a table
    is read from the cache only.
    """

    def __init__(
        self,
        *,
        cache: CacheConfig | Cache,
        archive: ArchiveLocation | None = None,
        raw_transport: RawTransportFactory | None = None,
        policy: Policy | str = DEFAULT_POLICY,
        require_least_privilege: bool = False,
        router: Router | None = None,
    ) -> None:
        if isinstance(cache, CacheConfig):
            cache = Cache(cache)
        if not isinstance(cache, Cache):
            raise TypeError("A client reads through a CacheConfig or a Cache.")
        if archive is not None and not isinstance(archive, ArchiveLocation):
            raise TypeError("The archive is selected with an ArchiveLocation.")
        if type(require_least_privilege) is not bool:
            raise TypeError("require_least_privilege is a bool.")
        if router is not None and not isinstance(router, Router):
            raise TypeError("The router is a Router.")
        self._cache = cache
        self._archive = archive
        self._policy = require_supported(policy)
        self._require_least_privilege = require_least_privilege
        self._router = router
        self._raw = RawFiles(cache, transport=raw_transport, policy=self._policy)
        self._tables = Tables(self)
        self._relational = Relational(self)  # A8

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        policy: Policy | str | None = None,
        raw_transport: RawTransportFactory | None = None,
    ) -> DataClient:
        """Configure a client from the environment (the process's when ``environ`` is ``None``).

        Read here: the cache's ``DATA_PLATFORM_CACHE_DIR``, ``DATA_PLATFORM_RAW_CACHE`` and
        ``DATA_PLATFORM_CURATED_CACHE`` (see :meth:`~data_platform_access.cache.CacheConfig.
        from_env`); ``DATA_PLATFORM_ARCHIVE`` (``local`` or ``r2``; unset, no archive) and
        ``DATA_PLATFORM_ARCHIVE_ROOT`` (a local archive's directory);
        ``DATA_PLATFORM_POLICY`` (unless ``policy`` is given);
        ``DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE``; and ``DATA_PLATFORM_TARGETS``, which, when
        set, gives the client a :class:`~data_platform_access.router.Router` whose targets are
        read from the same environment when a location is read (see :mod:`~data_platform_
        access.targets`). Empty values count as unset. Credentials are never read here: the R2
        archive's are resolved by connectors' ``curated-read`` role, from the same environment,
        when the archive is first needed. A setting that is missing or invalid raises
        data-platform-core's ``ConfigurationError``, which names it and never shows its value.
        The raw transport is selected in code only.
        """
        settings = os.environ if environ is None else environ
        chosen = policy if policy is not None else _setting(settings, POLICY_VARIABLE)
        return cls(
            cache=CacheConfig.from_env(settings),
            archive=_archive_from_env(settings, environ),
            raw_transport=raw_transport,
            policy=DEFAULT_POLICY if chosen is None else chosen,
            require_least_privilege=_flag(settings, LEAST_PRIVILEGE_VARIABLE),
            router=None
            if _setting(settings, TARGETS_VARIABLE) is None
            else Router(Targets(environ)),
        )

    @property
    def cache(self) -> Cache:
        """The verified cache every read goes through: ``usage``, ``verify``, ``invalidate``."""
        return self._cache

    @property
    def raw(self) -> RawFiles:
        """Raw registry files and raw contracts, through the same cache and the raw transport."""
        return self._raw

    @property
    def tables(self) -> Tables:
        """Partitioned tables, read through the same cache, archive and policy."""
        return self._tables

    @property
    def relational(self) -> Relational:
        """Tables read as from SQL, verified (A8): ``select``, through the same router."""
        return self._relational

    @property
    def analytics(self) -> Analytics:
        """Federated queries over pinned datasets, read through this client (A10b).

        Each query reads its datasets with :meth:`load` and runs one SELECT over them in a
        locked-down local DuckDB (:mod:`~data_platform_access.analytics`, the ``duckdb`` extra,
        imported only when a query runs).
        """
        from data_platform_access.analytics import Analytics

        return Analytics(self)

    @property
    def archive(self) -> ArchiveLocation | None:
        """The curated archive a ``canonical`` miss is read from, or ``None``."""
        return self._archive

    @property
    def policy(self) -> Policy:
        """The policy of a call that names none."""
        return self._policy

    @property
    def require_least_privilege(self) -> bool:
        """Whether an archive credential broader than the read-only one is refused."""
        return self._require_least_privilege

    @property
    def router(self) -> Router | None:
        """The router of placement catalogues' tables, or ``None`` (the cache only)."""
        return self._router

    # A9 document reads.
    @property
    def documents(self) -> Documents:
        """Pages of pinned tables' documents, verified (:mod:`~data_platform_access.documents`).

        The module is imported on first use, which registers the reader of MongoDB serving
        copies (``mongodb``/``documents`` locations) for ``load`` and ``stream`` as well.
        """
        from data_platform_access.documents import Documents

        return Documents(self)

    def _session(self, policy: Policy | str | None) -> _Session:
        return _Session(self, require_supported(self._policy if policy is None else policy))

    def _cached(self, kind: EntryKind, version: str) -> bool:
        path = self._cache.path(kind, version)
        return path.exists() or path.is_symlink()

    def _call(self, policy: Policy | str | None, version: object) -> _Session:
        """The session of one load or stream, decided without reading anything.

        Routed when the cache holds ``version`` as a placement catalogue. Pending (routed until
        :meth:`_recognise` asks the archive) for a client with a router and an archive, under
        ``canonical``, ``preferred`` and ``remote``, when the cache holds the version as no
        catalogue. Otherwise a v1 or v2 session, under a policy this version supports for them.
        """
        selected = parse_policy(self._policy if policy is None else policy)
        if (
            selected not in ROUTED_POLICIES
            or not isinstance(version, str)
            or _SHA256.fullmatch(version) is None
        ):
            return _Session(self, require_supported(selected))
        if self._cached(EntryKind.CATALOGUE_V4, version):
            return _Session(self, selected, routed=True)
        known = any(self._cached(kind, version) for kind, _ in _CATALOGUES)
        if self._router is None or self._archive is None or selected not in _PROBED or known:
            return _Session(self, require_supported(selected))
        return _Session(self, selected, routed=True, pending=True)

    def _recognise(self, session: _Session, version: str, provider: str | None) -> _Session:
        """Settle a pending session, after every argument is checked; check ``remote``'s provider.

        One read of ``catalog/v4/<version>.json`` from the archive: when it holds the object, the
        version is a placement catalogue (verified into the cache); when it holds none, the
        version is a v1 or v2 one, read as before through the archive store already opened.
        """
        if session.pending:
            try:
                session.resolve(EntryKind.CATALOGUE_V4, version, None)
            except ResolutionError as error:
                if not isinstance(error.__cause__, FileNotFoundError):
                    raise
                plain = _Session(self, require_supported(session.policy))
                plain.adopt(session)
                return plain
            session.pending = False
        if session.routed and session.policy is Policy.REMOTE and provider is None:
            raise ValueError(
                "The remote policy reads the one location the call names: give its provider ID."
            )
        return session

    # Discovery.

    def _sync(self, session: _Session) -> None:
        """Verify every catalogue the archive lists into the cache."""
        limit = self._cache.config.max_manifest_bytes
        for kind, prefix in _CATALOGUES:
            store = session.store(kind)
            try:
                objects = store.list_objects(f"{prefix}/")
            except Exception as error:
                raise ResolutionError(
                    f"Listing the catalogues under {prefix}/ failed ({type(error).__name__}); "
                    "no other location is tried.",
                    policy=session.policy,
                    locations=session.locations(kind),
                    cause=error,
                ) from error
            identities: list[str] = []
            for item in objects:
                if not item.key.startswith(f"{prefix}/"):
                    continue
                match = re.fullmatch(re.escape(prefix) + r"/([0-9a-f]{64})\.json", item.key)
                if match is None or item.size_bytes > limit:
                    raise ResolutionError(
                        f"The archive holds an object under {prefix}/ that is not a catalogue "
                        f"within the {limit}-byte limit; nothing is listed.",
                        policy=session.policy,
                        locations=session.locations(kind),
                    )
                identities.append(match.group(1))
            if len(identities) > MAX_CATALOGUES:
                raise ResolutionError(
                    f"The archive lists more than {MAX_CATALOGUES} catalogues under {prefix}/.",
                    policy=session.policy,
                    locations=session.locations(kind),
                )
            for identity in identities:
                session.resolve(kind, identity, None)

    def _discover(self, session: _Session, query: str | None) -> tuple[DatasetVersion, ...]:
        """The tables of every cached catalogue (after a sync under ``canonical``)."""
        if session.location is not None:
            self._sync(session)
        for kind, prefix in _CATALOGUES:
            directory = self._cache.root(kind) / prefix
            if directory.is_dir():
                for path in sorted(directory.glob("*.json")):
                    if _SHA256.fullmatch(path.stem):
                        # A corrupt catalogue fails closed, with the cache's error.
                        self._cache.lookup(kind, path.stem, policy=session.policy)
        root = self._cache.root(EntryKind.CATALOGUE_V2)
        catalog = DataCatalog(root)
        partitioned = PartitionCatalog(root)
        try:
            whole = catalog.list() if query is None else catalog.search(query)
            parts = partitioned.list() if query is None else partitioned.search(query)
        except (ValueError, OSError, RegistryError) as error:
            raise ResolutionError(
                f"The cached catalogues could not be read ({type(error).__name__}); a "
                "catalogue there is not one the lakehouse reads.",
                policy=session.policy,
                locations=(self._cache.location(EntryKind.CATALOGUE_V2),),
                cause=error,
            ) from error
        return (
            *(DatasetVersion.from_entry(entry) for entry in whole),
            *(DatasetVersion.from_partitioned(entry) for entry in parts),
        )

    @staticmethod
    def _select(
        found: tuple[DatasetVersion, ...],
        layer: str | None,
        source: str | None,
        column: str | None,
    ) -> tuple[DatasetVersion, ...]:
        return tuple(
            item
            for item in found
            if (layer is None or item.layer == layer)
            and (source is None or source in item.sources)
            and (column is None or column in item.columns)
        )

    def list(
        self,
        *,
        layer: str | None = None,
        source: str | None = None,
        column: str | None = None,
        policy: Policy | str | None = None,
    ) -> tuple[DatasetVersion, ...]:
        """Every table of every catalogue, optionally of one layer, source or column.

        Under ``offline`` (or without an archive), the catalogues in the cache; under
        ``canonical`` with an archive, every catalogue it lists, each verified into the cache
        first. In the lakehouse's order: the v1 catalogues, then the v2 ones, then the
        partitioned v3 ones, each by identity, and each catalogue's tables in its own order;
        never by date.
        """
        filters = [
            _text_filter(value, name)
            for value, name in zip((layer, source, column), _DISCOVERY_FILTERS, strict=True)
        ]
        session = self._session(policy)
        return self._select(self._discover(session, None), *filters)

    def search(
        self, query: str, *, policy: Policy | str | None = None, **filters: str
    ) -> tuple[DatasetVersion, ...]:
        """The tables whose description contains every word of ``query`` (without case).

        ``query`` is matched as the lakehouse's ``DataCatalog.search`` (and, for partitioned
        tables, ``PartitionCatalog.search``) matches it: against the table's whole discovery
        record (IDs, descriptions, columns, sources). ``filters`` are :meth:`list`'s ``layer``,
        ``source`` and ``column``.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("A search query is a nonempty string.")
        unknown = sorted(set(filters) - set(_DISCOVERY_FILTERS))
        if unknown:
            raise TypeError(
                f"Unknown search filter {unknown[0]!r}; the filters are layer, source, column."
            )
        values = [_text_filter(filters.get(name), name) for name in _DISCOVERY_FILTERS]
        session = self._session(policy)
        return self._select(self._discover(session, query), *values)

    def versions(
        self, dataset: str, *, policy: Policy | str | None = None
    ) -> tuple[DatasetVersion, ...]:
        """Every version of one table, in the order of their catalogue identities.

        As in :meth:`list`, the v1 and v2 versions come first, then the partitioned ones (whose
        ``partition_set`` is set), each by identity. There is no "latest": choose a version and
        pin its ``version``. A dataset with no version is an empty tuple.
        """
        session = self._session(policy)
        _dataset(dataset, session.policy)
        return tuple(
            item
            for item in self._select(self._discover(session, None), None, None, None)
            if item.dataset_id == dataset
        )

    # Retrieval.

    def _entry(self, session: _Session, dataset: str, version: str) -> TableEntry:
        """The table's entry in the catalogue ``version``, read verified."""
        generic = dataset not in registry.definitions()
        kind = EntryKind.CATALOGUE_V2 if generic else EntryKind.CATALOGUE_V1
        partitioned = self._cache.path(EntryKind.CATALOGUE_V3, version)
        if partitioned.exists() or partitioned.is_symlink():
            raise ResolutionError(
                f"The catalogue {version} is a partitioned (version 3) catalogue: its tables are "
                "read with tables.partitions. Nothing was fetched.",
                policy=session.policy,
                locations=(self._cache.location(EntryKind.CATALOGUE_V3),),
            )
        if self._cached(EntryKind.CATALOGUE_V4, version):
            raise ResolutionError(
                f"The catalogue {version} is a placement (version 4) catalogue: its tables are "
                "read with load and stream. Nothing was fetched.",
                policy=session.policy,
                locations=(self._cache.location(EntryKind.CATALOGUE_V4),),
            )
        cached = session.resolve(kind, version, None)
        payload = _verified_bytes(session, kind, cached.path, version, None)
        try:
            entries = parse_manifest(payload, version)
        except (ValueError, RegistryError) as error:
            raise ResolutionError(
                f"The catalogue {version} is not a catalogue the lakehouse reads "
                f"({type(error).__name__}).",
                policy=session.policy,
                locations=session.locations(kind),
                cause=error,
            ) from error
        if any((entry.generic_details is not None) != generic for entry in entries):
            raise ResolutionError(
                f"The catalogue {version} is in the wrong version namespace for {dataset}.",
                policy=session.policy,
                locations=session.locations(kind),
            )
        matching = [entry for entry in entries if entry.definition.dataset_id == dataset]
        if len(matching) != 1:
            raise ResolutionError(
                f"The catalogue {version} holds no table {dataset}; another version is never "
                "tried.",
                policy=session.policy,
                locations=session.locations(kind),
            )
        return matching[0]

    @staticmethod
    def _check_columns(session: _Session, entry: TableEntry, names: Sequence[str]) -> None:
        unknown = outputs.missing(names, [name for name, _ in entry.definition.columns])
        if unknown:
            raise ResolutionError(
                f"The table {entry.definition.dataset_id} at {entry.catalog_sha256} has no "
                f"column {shown(unknown[0])}; nothing was fetched.",
                policy=session.policy,
                locations=session.locations(EntryKind.PARQUET),
            )

    @staticmethod
    def _metadata(session: _Session, entry: TableEntry, cached: CachedEntry) -> RetrievalMetadata:
        return _record(
            session,
            entry.definition.dataset_id,
            entry.catalog_sha256,
            entry.parquet_sha256,
            entry.size_bytes,
            cached,
        )

    def _table(
        self, session: _Session, dataset: str, version: str, needed: Sequence[str]
    ) -> tuple[TableEntry, CachedEntry]:
        entry = self._entry(session, dataset, version)
        self._check_columns(session, entry, needed)
        # The cache checks the pinned size against its limits before anything is fetched.
        cached = session.resolve(EntryKind.PARQUET, entry.parquet_sha256, entry.size_bytes)
        return entry, cached

    @staticmethod
    def _base(session: _Session, base: BaseCatalogue) -> Sequence[TableEntry]:
        """The entries of a placement catalogue's base, read verified: cache, then archive."""
        kind = EntryKind.CATALOGUE_V1 if base.schema_version == 1 else EntryKind.CATALOGUE_V2
        version = base.catalog_sha256
        cached = session.resolve(kind, version, None)
        payload = _verified_bytes(session, kind, cached.path, version, None)
        try:
            return parse_manifest(payload, version)
        except (ValueError, RegistryError) as error:
            raise ResolutionError(
                f"The base catalogue {version} is not a catalogue the lakehouse reads "
                f"({type(error).__name__}).",
                policy=session.policy,
                locations=session.locations(kind),
                cause=error,
            ) from error

    def _catalogue(self, session: _Session, version: str) -> PlacementCatalogue:
        """The placement catalogue ``version`` and its base, read verified and bound."""
        kind = EntryKind.CATALOGUE_V4
        cached = session.resolve(kind, version, None)
        payload = _verified_bytes(session, kind, cached.path, version, None)
        try:
            return placements.parse(payload, version, lambda base: self._base(session, base))
        except PlacementError as error:
            raise ResolutionError(
                f"The placement catalogue {version} was refused: {error}",
                policy=session.policy,
                locations=session.locations(kind),
                cause=error,
            ) from error

    def _placement(self, session: _Session, dataset: str, version: str) -> Placement:
        """The table's placement in the placement catalogue ``version``, read verified."""
        kind = EntryKind.CATALOGUE_V4
        placement = self._catalogue(session, version).placement(dataset)
        if placement is None:
            raise ResolutionError(
                f"The placement catalogue {version} holds no table {dataset}; another version "
                "is never tried.",
                policy=session.policy,
                locations=session.locations(kind),
            )
        return placement

    def _artifact_reader(
        self, router: Router, location: Location, policy: Policy, locations: tuple[str, ...]
    ) -> ArtifactReader:
        """Build the reader of one location, from its provider's local target setting."""
        with _target_errors(location, policy, locations):
            reader = router.targets.open(
                location, require_least_privilege=self._require_least_privilege
            )
        if not isinstance(reader, ArtifactReader):
            raise ResolutionError(
                f"The reader of {location.label} does not open Parquet artifacts.",
                policy=policy,
                locations=locations,
            )
        return reader

    def _read_rows(
        self,
        router: Router,
        placement: Placement,
        location: Location,
        policy: Policy,
        rows: _Rows | None,
        cache_location: str,
    ) -> Retrieved[Any]:
        """Read a serving copy of rows: limits, its target, its RowReader, verified rows.

        The policy and the limits (the cache's Parquet limit, and the serving row limit) are
        checked before the target is opened; the reader installed for the location's engine
        and format must be a :class:`~data_platform_access.serving.RowReader`, refused before
        anything is read otherwise. :func:`~data_platform_access.serving.read_serving` reads
        the whole table, verifies it, then applies ``rows``' columns and filters.
        """
        locations = (cache_location, location.label)
        if rows is None:
            raise ResolutionError(
                f"{location.label.capitalize()} is a serving copy read as rows: it holds no "
                "Parquet artifact, and this read needs the verified file. Nothing was requested.",
                policy=policy,
                locations=locations,
            )
        limit = self._cache.config.max_artifact_bytes
        serving.check_limits(
            placement, location, policy=policy, max_bytes=limit, locations=(cache_location,)
        )
        with _target_errors(location, policy, locations):
            reader = router.targets.open(
                location, require_least_privilege=self._require_least_privilege
            )
            setting: TargetSetting = router.targets.setting(location.provider_id)
        if not isinstance(reader, serving.RowReader):
            raise ResolutionError(
                f"The reader installed for {location.engine}/{location.format} locations is not "
                f"a RowReader, so {location.label} cannot be read as rows. Nothing was read.",
                policy=policy,
                locations=locations,
            )
        return serving.read_serving(
            placement,
            location,
            reader,
            setting,
            policy=policy,
            columns=rows.columns,
            filters=rows.filters,
            max_bytes=limit,
            locations=(cache_location,),
        )

    def _placed(
        self,
        session: _Session,
        dataset: str,
        version: str,
        needed: Sequence[str],
        provider: str | None,
        rows: _Rows | None = None,
    ) -> _PlacedRead:
        """Read one table of a placement catalogue: the cache, then where the router says."""
        placement = self._placement(session, dataset, version)
        return self._read_placed(session, placement, needed, provider, rows)

    def _read_placed(
        self,
        session: _Session,
        placement: Placement,
        needed: Sequence[str],
        provider: str | None,
        rows: _Rows | None = None,
    ) -> _PlacedRead:
        """Read one placed table: the cache, then where the router says.

        A location with a Parquet receipt is read as bytes, verified into the cache. A serving
        location with a content receipt is read as rows (:meth:`_read_rows`), shaped by
        ``rows``; without ``rows`` (the path output, ``verify_placements``) it is refused before
        anything is requested, which ``preferred`` moves on from.
        """
        dataset, version = placement.dataset_id, placement.catalog_sha256
        entry = placement.entry
        self._check_columns(session, entry, needed)
        policy = session.policy
        sha256, size = entry.parquet_sha256, entry.size_bytes
        cache_location = self._cache.location(EntryKind.PARQUET)
        request = Request(
            dataset_id=dataset,
            catalog_sha256=version,
            policy=policy,
            size_bytes=size,
            cached=self._cached(EntryKind.PARQUET, sha256),
            provider_id=provider,
        )
        if self._router is None and not request.cached and policy is not Policy.OFFLINE:
            raise ResolutionError(
                f"The table {dataset} at {version} is not in the cache, and this client has no "
                "router to read a placement catalogue's locations; nothing was requested.",
                policy=policy,
                locations=(cache_location,),
            )
        router = _CACHE_ONLY if self._router is None else self._router
        route = router.route(request, placement, cache_location=cache_location)
        chosen: Location | None = None
        least_privilege: bool | None = None
        if route.from_cache:
            cached = self._cache.resolve_routed(EntryKind.PARQUET, sha256, size, policy=policy)
        else:
            readers: dict[str, ArtifactReader] = {}

            def attempt(location: Location) -> CachedEntry | Retrieved[Any]:
                if location.receipt.verified == "content_sha256":
                    return self._read_rows(
                        router, placement, location, policy, rows, cache_location
                    )
                locations = (cache_location, location.label)

                @contextmanager
                def opener() -> Iterator[tuple[int, BinaryIO]]:
                    reader = self._artifact_reader(router, location, policy, locations)
                    readers[location.provider_id] = reader
                    with reader.open_artifact(sha256) as (length, stream):
                        yield length, stream

                fetcher = Fetcher(location.label, opener)
                return self._cache.resolve_routed(
                    EntryKind.PARQUET, sha256, size, policy=policy, fetcher=fetcher
                )

            chosen, value = router.read(route, attempt, cache_location=cache_location)
            if isinstance(value, Retrieved):
                return _PlacedRead(entry, value.records[0], rows=value.value)
            cached = value
            least_privilege = readers[chosen.provider_id].least_privilege
        from_cache = cached.from_cache
        metadata = RetrievalMetadata(
            dataset_id=dataset,
            catalog_sha256=version,
            artifact_sha256=sha256,
            size_bytes=size,
            policy=policy,
            provider_id=LOCAL_PROVIDER if chosen is None or from_cache else chosen.provider_id,
            role=ROLE if chosen is None or from_cache else chosen.role,
            transport="cache" if chosen is None or from_cache else "archive",
            from_cache=from_cache,
            verified=True,
            least_privilege=None if chosen is None or from_cache else least_privilege,
        )
        return _PlacedRead(entry, metadata, cached)

    def describe(
        self, dataset: str, *, version: str, policy: Policy | str | None = None
    ) -> dict[str, object]:
        """The discovery record of one table at one version; only its catalogue is read."""
        session = self._session(policy)
        entry = self._entry(
            session, _dataset(dataset, session.policy), _version(version, session.policy)
        )
        return entry.describe()

    def load(
        self,
        dataset: str,
        *,
        version: str,
        columns: Sequence[str] = (),
        filters: Sequence[Filter] = (),
        output: Output = "arrow",
        policy: Policy | str | None = None,
        provider: str | None = None,
    ) -> Retrieved[Any]:
        """Load one table at one version, verified, as ``output``.

        ``version`` is the catalogue's full SHA-256; the table must be in it. ``columns``
        projects and ``filters`` select rows (see :mod:`~data_platform_access.outputs`);
        ``output="path"`` returns the verified cache file itself and takes neither. The
        arguments, and the output's extra, are checked before anything is read; the columns
        and the size before the table is fetched. A placement catalogue's table (``version``
        its identity) is read through the router, under ``offline``, ``canonical``, ``local``,
        ``preferred`` or ``remote``; ``provider`` names the one location ``remote`` reads, and
        is given under ``remote`` only.
        """
        session = self._call(policy, version)
        _dataset(dataset, session.policy)
        _version(version, session.policy)
        _check_provider(provider, session.policy)
        selected = outputs.check_columns(columns)
        conditions = outputs.check_filters(filters)
        chosen = outputs.check_output(output)
        if chosen == "path" and (selected or conditions):
            raise ValueError(
                "The path output is the whole verified file: it takes no columns or filters."
            )
        outputs.require(chosen)
        needed = outputs.referenced(selected, conditions)
        session = self._recognise(session, version, provider)
        if session.routed:
            rows = None if chosen == "path" else _Rows(selected, conditions)
            read = self._placed(session, dataset, version, needed, provider, rows)
            if read.cached is None:
                return Retrieved(outputs.convert(read.rows, chosen), read.metadata)
            entry, cached, metadata = read.entry, read.cached, read.metadata
        else:
            entry, cached = self._table(session, dataset, version, needed)
            metadata = self._metadata(session, entry, cached)
        if chosen == "path":
            return Retrieved(cached.path, metadata)
        payload = _verified_bytes(
            session, EntryKind.PARQUET, cached.path, entry.parquet_sha256, entry.size_bytes
        )
        try:
            table = outputs.read_table(payload, selected, conditions)
        except outputs.SelectionError:
            raise
        except Exception as error:
            raise ResolutionError(
                f"The verified table {entry.parquet_sha256} could not be read as Parquet "
                f"({type(error).__name__}).",
                policy=session.policy,
                locations=(session.cache.location(EntryKind.PARQUET),),
                cause=error,
            ) from error
        return Retrieved(outputs.convert(table, chosen), metadata)

    def stream(
        self,
        dataset: str,
        *,
        version: str,
        columns: Sequence[str] = (),
        batch_size: int = outputs.DEFAULT_BATCH_SIZE,
        policy: Policy | str | None = None,
        provider: str | None = None,
    ) -> Retrieved[Iterator[Any]]:
        """Load one table at one version, verified, as an iterator of Arrow record batches.

        The whole table is verified before the first batch: the iterator converts verified
        bytes held in memory and reads nothing else. ``version`` and ``provider`` are as in
        :meth:`load`.
        """
        session = self._call(policy, version)
        _dataset(dataset, session.policy)
        _version(version, session.policy)
        _check_provider(provider, session.policy)
        selected = outputs.check_columns(columns)
        size = outputs.check_batch_size(batch_size)
        session = self._recognise(session, version, provider)
        if session.routed:
            read = self._placed(session, dataset, version, selected, provider, _Rows(selected))
            if read.cached is None:
                return Retrieved(serving.batches(read.rows, size), read.metadata)
            entry, cached, metadata = read.entry, read.cached, read.metadata
        else:
            entry, cached = self._table(session, dataset, version, selected)
            metadata = self._metadata(session, entry, cached)
        payload = _verified_bytes(
            session, EntryKind.PARQUET, cached.path, entry.parquet_sha256, entry.size_bytes
        )
        return Retrieved(outputs.iter_batches(payload, selected, size), metadata)

    def resolve_contract(
        self, path: Path, *, policy: Policy | str | None = None
    ) -> Retrieved[dict[str, object]]:
        """Resolve an article-data-v1 contract: every pinned table verified into the cache.

        The contract is read and checked first (``contracts.article.read_contract``). Then
        every dependency's catalogue is read, and its Parquet pin compared with the catalogue's,
        before any table is fetched: a pin that disagrees with its catalogue fails, and nothing
        is substituted. The tables' sizes are checked against the cache's limit and budget
        together. The value is the lab's report (``contracts.article.resolve_contract``, run
        offline over the verified cache); the metadata has one record per dependency.
        """
        session = self._session(policy)
        if not isinstance(path, Path | str):
            raise TypeError("An article contract is a path.")
        contract_path = Path(path)
        try:
            contract = read_contract(contract_path)
        except (ValueError, OSError, RegistryError) as error:
            raise ResolutionError(
                f"The article contract {shown(contract_path.name)} was refused "
                f"({type(error).__name__}): it could not be read, or it is not a valid "
                "article-data-v1 contract. Nothing was fetched.",
                policy=session.policy,
                cause=error,
            ) from error
        entries: list[TableEntry] = []
        for number, item in enumerate(contract.dependencies, 1):
            pin = item.pin
            entry = self._entry(session, pin.dataset_id, pin.catalog_sha256)
            if entry.parquet_sha256 != pin.parquet_sha256:
                raise ResolutionError(
                    f"Dependency {number} ({item.name}) pins the table {pin.parquet_sha256} of "
                    f"{pin.dataset_id}, but its catalogue {pin.catalog_sha256} holds "
                    f"{entry.parquet_sha256}: the pin disagrees with its catalogue, and no "
                    "other version is tried. No table was fetched.",
                    policy=session.policy,
                    locations=session.locations(EntryKind.PARQUET),
                )
            self._check_columns(session, entry, pin.columns)
            entries.append(entry)
        _check_budget(
            session,
            [(entry.parquet_sha256, entry.size_bytes) for entry in entries],
            whole="The contract",
            unit="table",
        )
        records: list[RetrievalMetadata] = []
        for entry in entries:
            cached = session.resolve(EntryKind.PARQUET, entry.parquet_sha256, entry.size_bytes)
            records.append(self._metadata(session, entry, cached))
        try:
            # Offline over the verified cache: the catalogue has no store and reads nothing else.
            report = resolve_article(DataCatalog(self._cache.root(EntryKind.PARQUET)), contract)
        except (ValueError, OSError, RegistryError) as error:
            raise ResolutionError(
                f"The verified tables could not be resolved from the cache "
                f"({type(error).__name__}); the cache changed while the contract was resolved.",
                policy=session.policy,
                locations=(self._cache.location(EntryKind.PARQUET),),
                cause=error,
            ) from error
        return Retrieved(report, tuple(records))

    def verify_placements(
        self, version: str, *, policy: Policy | str | None = None
    ) -> Retrieved[dict[str, object]]:
        """Prove a placement catalogue's content hashes against its tables' canonical Parquet.

        ``version`` is the placement catalogue's full SHA-256. The catalogue and its base are
        read as ``load`` reads them (the cache, then under ``canonical`` or ``local`` the
        archive), verified and bound. The sizes of the tables to fetch are checked against the
        cache's limit and budget together, before any is fetched. Then each table, in dataset
        order: its canonical Parquet is read verified by its Parquet SHA-256 from the cache or,
        under ``canonical`` or ``local``, from its one canonical location through the router
        (never another location, never another version; a refused or failed location fails the
        call), and the canonical content hash of its rows (:func:`~data_platform_access.content.
        content_sha256_of_parquet`, in the base entry's declared columns and row count) is
        compared with the one the catalogue records. The first mismatch raises
        :class:`~data_platform_access.errors.VerificationFailed`, and no later table is read.

        ``policy`` is ``offline``, ``canonical`` or ``local`` (the client's when ``None``):
        ``local`` reads exactly as ``canonical`` (``CANONICAL_READS``), so it proves the same
        canonical Parquet, and its records name ``local``. Every other policy is
        :class:`~data_platform_access.errors.PolicyNotSupported`. A version the cache
        holds as a v1, v2 or v3 catalogue is refused. The value is a report: the identity, the
        base, the policy, and per table its dataset ID, Parquet SHA-256, the content hash found,
        and ``status`` ``verified`` (it equals the recorded one) or ``unrecorded`` (the
        catalogue records none); the metadata has one record per table read. It is never run
        implicitly, by ``load`` or anything else.
        """
        selected = parse_policy(self._policy if policy is None else policy)
        if selected not in _VERIFYING:
            raise PolicyNotSupported(
                "verify_placements reads each table's canonical Parquet from the cache, then "
                "from its one canonical location, and nothing else: it runs under offline, "
                f"canonical or local, and {selected.value} is refused rather than replaced by "
                "another policy.",
                policy=selected,
            )
        _version(version, selected)
        for kind, _ in _CATALOGUES:
            if self._cached(kind, version):
                raise ResolutionError(
                    f"The catalogue {version} is a {kind.value} catalogue, not a placement "
                    "catalogue: only a placement catalogue records content hashes, and no other "
                    "version is tried. Nothing was fetched.",
                    policy=selected,
                    locations=(self._cache.location(kind),),
                )
        session = _Session(self, selected, routed=True)
        catalogue = self._catalogue(session, version)
        _check_budget(
            session,
            [(item.entry.parquet_sha256, item.entry.size_bytes) for item in catalogue.placements],
            whole="The placement catalogue",
            unit="table",
            fetches=selected in CANONICAL_READS,
        )
        cache_location = self._cache.location(EntryKind.PARQUET)
        tables: list[dict[str, object]] = []
        records: list[RetrievalMetadata] = []
        for placement in catalogue.placements:
            # Without rows, a serving copy of rows is never read: only Parquet artifacts are.
            read = self._read_placed(session, placement, (), None)
            entry, cached, metadata = read.entry, read.cached, read.metadata
            if cached is None:
                raise ResolutionError(
                    f"The table {placement.dataset_id} was not read as its Parquet artifact.",
                    policy=selected,
                    locations=(self._cache.location(EntryKind.PARQUET),),
                )
            sha256, dataset = entry.parquet_sha256, placement.dataset_id
            payload = _verified_bytes(
                session, EntryKind.PARQUET, cached.path, sha256, entry.size_bytes
            )
            locations = (cache_location, placement.canonical.label)
            try:
                found = content.content_sha256_of_parquet(
                    payload, columns=entry.definition.columns, rows=entry.rows
                )
            except content.ContentError as error:
                raise VerificationFailed(
                    f"The canonical Parquet {sha256} of {dataset} is not the table its base "
                    f"catalogue declares, so its content hash cannot be computed: {error} The "
                    f"placement catalogue {version} is not proven.",
                    policy=selected,
                    locations=locations,
                    cause=error,
                ) from error
            recorded = placement.content_sha256
            if recorded is not None and found != recorded:
                raise VerificationFailed(
                    f"The placement catalogue {version} records the content_sha256 {recorded} "
                    f"for {dataset}, but the rows of its canonical Parquet {sha256} hash to "
                    f"{found}: the catalogue is not proven ({len(tables)} table(s) verified "
                    "before it), and no other location or version is tried.",
                    policy=selected,
                    locations=locations,
                )
            tables.append(
                {
                    "dataset_id": dataset,
                    "parquet_sha256": sha256,
                    "content_sha256": found,
                    "status": "unrecorded" if recorded is None else "verified",
                }
            )
            records.append(metadata)
        report: dict[str, object] = {
            "catalog_sha256": version,
            "base": catalogue.base.describe(),
            "policy": selected.value,
            "tables": tables,
        }
        return Retrieved(report, tuple(records))


class Tables:
    """Partitioned tables: selected partitions of one pinned table, verified, as one Arrow table.

    The lakehouse archives a partitioned table as a version 3 catalogue
    (``catalog/v3/<sha256>.json``) that lists, for each table, an integer partition column and
    its shards (``parquet/v1/<sha256>.parquet``), each holding the rows of one partition value,
    and a partition set: the SHA-256 of that shard inventory. A read names the table, the
    catalogue (``version``) and the partition set, both full SHA-256s, and the partition values
    it wants; only their shards are read.

    Every read follows the client's rules (see :mod:`~data_platform_access.client`): one policy
    per call; under ``canonical`` the cache, then the client's one archive, opened only on a
    miss, at most once per call, and nothing else after a failure; under ``offline`` the cache
    alone, with no archive constructed. Made by :class:`DataClient`, as ``client.tables``.
    """

    def __init__(self, client: DataClient) -> None:
        if not isinstance(client, DataClient):
            raise TypeError("Tables reads through a DataClient.")
        self._client = client

    @property
    def client(self) -> DataClient:
        """The client whose cache, archive, policy and least-privilege setting are used."""
        return self._client

    def _entry(
        self, session: _Session, dataset: str, version: str, partition_set: str
    ) -> PartitionedEntry:
        """The table's entry in the partitioned catalogue ``version``, read verified.

        The lakehouse's parser checks the catalogue's identity, every table's partition set
        against its shard inventory and the shards' order; the pin's partition set is then
        compared with the table's.
        """
        kind = EntryKind.CATALOGUE_V3
        cached = session.resolve(kind, version, None)
        payload = _verified_bytes(session, kind, cached.path, version, None)
        try:
            entries = parse_partitioned(payload, version)
        except (ValueError, RegistryError) as error:
            raise ResolutionError(
                f"The catalogue {version} is not a partitioned catalogue the lakehouse reads "
                f"({type(error).__name__}).",
                policy=session.policy,
                locations=session.locations(kind),
                cause=error,
            ) from error
        matching = [entry for entry in entries if entry.source.definition.dataset_id == dataset]
        if len(matching) != 1:
            raise ResolutionError(
                f"The partitioned catalogue {version} holds no table {dataset}; another version "
                "is never tried.",
                policy=session.policy,
                locations=session.locations(kind),
            )
        entry = matching[0]
        if entry.partition_set_sha256 != partition_set:
            raise ResolutionError(
                f"The table {dataset} at {version} has the partition set "
                f"{entry.partition_set_sha256}, not {partition_set}: the pin disagrees with its "
                "catalogue, and no other partition set is tried. No shard was fetched.",
                policy=session.policy,
                locations=session.locations(kind),
            )
        return entry

    @staticmethod
    def _shards(
        session: _Session, entry: PartitionedEntry, values: tuple[int, ...]
    ) -> tuple[Shard, ...]:
        """The shards of the selected values (all of them for none), in the catalogue's order."""
        known = {shard.value for shard in entry.shards}
        unknown = [value for value in values if value not in known]
        if unknown:
            raise ResolutionError(
                f"The table {entry.source.definition.dataset_id} at "
                f"{entry.source.catalog_sha256} has no partition {entry.partition_column} = "
                f"{unknown[0]}; nothing was fetched.",
                policy=session.policy,
                locations=session.locations(EntryKind.PARQUET),
            )
        return tuple(shard for shard in entry.shards if not values or shard.value in values)

    def _recheck(
        self,
        session: _Session,
        entry: PartitionedEntry,
        values: tuple[int, ...],
        shards: tuple[Shard, ...],
    ) -> None:
        """Run the lakehouse's selection offline over the verified cache.

        ``PartitionCatalog.load`` is given no store: it reads nothing but the cache, checks the
        pin and the values again, and re-verifies every selected shard. Its files must be the
        shards selected here.
        """
        cache = self._client.cache
        source = entry.source
        try:
            report = PartitionCatalog(cache.root(EntryKind.PARQUET)).load(
                source.definition.dataset_id,
                source.catalog_sha256,
                entry.partition_set_sha256,
                values=values,
            )
        except (ValueError, OSError, RegistryError) as error:
            raise ResolutionError(
                f"The verified shards could not be resolved from the cache "
                f"({type(error).__name__}); the cache changed while the partitions were read.",
                policy=session.policy,
                locations=(cache.location(EntryKind.PARQUET),),
                cause=error,
            ) from error
        files = report.get("files")
        expected = [
            {**shard.describe(), "path": str(cache.path(EntryKind.PARQUET, shard.sha256))}
            for shard in shards
        ]
        if files != expected:
            raise ResolutionError(
                "The lakehouse selected other shards than the catalogue names for these values; "
                "nothing is returned.",
                policy=session.policy,
                locations=(cache.location(EntryKind.PARQUET),),
            )

    def partitions(
        self,
        dataset: str,
        *,
        version: str,
        partition_set: str,
        values: Sequence[int] = (),
        output: Output = "arrow",
        policy: Policy | str | None = None,
    ) -> Retrieved[Any]:
        """Read the selected partitions of one partitioned table, verified, as ``output``.

        ``version`` is the partitioned catalogue's full SHA-256 and ``partition_set`` the
        table's partition set's, both as discovery shows them (``DatasetVersion.version`` and
        ``DatasetVersion.partition_set``). ``values`` are the partition values to read, each
        once; none reads every partition. Only the selected values' shards are read.

        Before anything is read: the arguments and the output's extra. Before any shard is
        fetched: the catalogue is read verified and parsed by the lakehouse (its identity, the
        partition set's identity over its shards), the pinned partition set is compared with
        the table's and every value with its partitions (an unknown one fails, and nothing else
        is tried), and the sizes of the shards to fetch are checked against the cache's limit
        and budget together. Then every selected shard is verified into the cache, the
        lakehouse's ``PartitionCatalog.load`` checks the selection again offline over the
        cache, and the shards' bytes, hashed once more as they are read, are concatenated into
        one Arrow table in the catalogue's order (by partition value, then part), whatever the
        order of ``values``.

        ``output`` is ``arrow``, ``batches``, ``records``, ``pandas`` or ``polars``; ``path``
        is a :class:`~data_platform_access.outputs.SelectionError`, as the shards are several
        files. The metadata is one record per shard read, in the same order.
        """
        session = self._client._session(policy)
        _dataset(dataset, session.policy)
        _version(version, session.policy)
        _partition_set(partition_set, session.policy)
        selected = _partition_values(values)
        chosen = outputs.check_output(output)
        if chosen == "path":
            raise SelectionError(
                "The path output is one verified file, and partitions are read from several "
                "shards: ask for arrow, batches, records, pandas or polars. Nothing was read."
            )
        outputs.require(chosen)
        entry = self._entry(session, dataset, version, partition_set)
        shards = self._shards(session, entry, selected)
        _check_budget(
            session,
            [(shard.sha256, shard.size_bytes) for shard in shards],
            whole="The selection",
            unit="shard",
        )
        records: list[RetrievalMetadata] = []
        for shard in shards:
            # The cache checks each shard's pinned size against its limits again, then fetches.
            cached = session.resolve(EntryKind.PARQUET, shard.sha256, shard.size_bytes)
            records.append(
                _record(session, dataset, version, shard.sha256, shard.size_bytes, cached)
            )
        self._recheck(session, entry, selected, shards)
        cache = self._client.cache
        payloads = [
            _verified_bytes(
                session,
                EntryKind.PARQUET,
                cache.path(EntryKind.PARQUET, shard.sha256),
                shard.sha256,
                shard.size_bytes,
            )
            for shard in shards
        ]
        try:
            table = outputs.read_shards(payloads)
        except Exception as error:
            raise ResolutionError(
                f"The verified shards of {dataset} at {version} could not be read as one "
                f"Parquet table ({type(error).__name__}).",
                policy=session.policy,
                locations=(cache.location(EntryKind.PARQUET),),
                cause=error,
            ) from error
        return Retrieved(outputs.convert(table, chosen), tuple(records))
