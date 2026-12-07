"""The data client: discover curated tables, and load pinned versions verified, as Arrow.

:class:`DataClient` reads the lakehouse's curated research archive: content-addressed
catalogues (``catalog/v1/<sha256>.json`` for the frozen v1 models, ``catalog/v2/<sha256>.json``
for generic Silver tables) and the Parquet tables they pin (``parquet/v1/<sha256>.parquet``).

* **Discovery** (:meth:`~DataClient.list`, :meth:`~DataClient.search`,
  :meth:`~DataClient.versions`) goes through the lakehouse's ``DataCatalog``, built over the
  verified cache and never given a store: under ``canonical`` with an archive, every catalogue
  the archive lists is first verified into the cache. A :class:`DatasetVersion` is one table
  at one catalogue version. There is no "latest": :meth:`~DataClient.versions` lists them all,
  in the order of their catalogue identities, never by date.
* **Retrieval** (:meth:`~DataClient.load`, :meth:`~DataClient.stream`,
  :meth:`~DataClient.resolve_contract`) needs the version: the catalogue's full SHA-256, which
  fixes the table's Parquet SHA-256 and size. A version that is not a full lowercase SHA-256,
  or a catalogue that does not hold the table, fails; another version is never tried. In an
  article contract, a Parquet pin that disagrees with its catalogue fails.

The rules, for every call:

* **One policy per call**, the client's unless the call names one. ``offline`` reads the
  verified cache only: no archive object is ever constructed, and a miss is
  :class:`~data_platform_access.errors.NotInCache`. ``canonical`` reads the cache, then exactly
  one location, the :class:`ArchiveLocation` the client was given (a local archive directory,
  or the R2 archive through data-platform-connectors' ``curated-read`` role), opened only when
  a read misses the cache or a discovery lists the archive, at most once per call. Without an
  archive, a miss is ``NotInCache``. Every other policy raises
  :class:`~data_platform_access.errors.PolicyNotSupported`, never lowered. Nothing switches
  to another location after a failure.
* **Every read is verified.** Catalogues and tables go through A1's
  :class:`~data_platform_access.cache.Cache`: re-hashed on every read, fetched with their
  declared length checked against the pin and their bytes against the SHA-256 before they are
  linked into place. The bytes a result is built from are read once more into memory and
  hashed again, so what is parsed is what was verified. A corrupt cache entry fails closed: it
  is not deleted, fetched again or replaced; only ``cache.invalidate`` removes it.
* **Limits before any fetch**: a table's size, from its catalogue entry (``TableEntry.size_bytes``),
  against the cache's limits and budget, and the tables of an article contract together.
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
from typing import Any, BinaryIO, Literal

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
from data_platform_lakehouse.archive.registry import RegistryError

from data_platform_access import outputs
from data_platform_access.cache import Cache, CacheConfig, CachedEntry, EntryKind, Fetcher
from data_platform_access.contracts.article import read_contract
from data_platform_access.contracts.article import resolve_contract as resolve_article
from data_platform_access.errors import (
    AccessError,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
    shown,
)
from data_platform_access.outputs import Filter, Output
from data_platform_access.policy import DEFAULT_POLICY, Policy, require_supported
from data_platform_access.raw import RawFiles, RawTransportFactory
from data_platform_access.result import RetrievalMetadata, Retrieved, Role

POLICY_VARIABLE = "DATA_PLATFORM_POLICY"
"""The client's policy: ``offline`` or ``canonical`` (the default)."""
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
)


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
    """

    dataset_id: str
    version: str
    """The catalogue's SHA-256: the value ``load`` takes as ``version``."""
    artifact_sha256: str
    """The SHA-256 of the table's Parquet file, fixed by the version."""
    size_bytes: int
    rows: int
    layer: str
    description: str
    columns: tuple[str, ...]
    sources: tuple[str, ...]
    """The registry datasets the table was curated from."""
    entry: TableEntry = field(repr=False, compare=False)
    """The lakehouse's catalogue entry."""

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

    def describe(self) -> dict[str, object]:
        """Return the lakehouse's discovery record of the table, as JSON-ready data."""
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
    """One call's reads: the verified cache, then the archive, opened at most once."""

    def __init__(self, client: DataClient, policy: Policy) -> None:
        self.cache = client.cache
        self.policy = policy
        self.location = client.archive if policy is Policy.CANONICAL else None
        """The archive this call may open; ``None`` under ``offline`` or without one."""
        self._require = client.require_least_privilege
        self._store: BlobStore | None = None
        self.provider_id = LOCAL_PROVIDER
        self.least_privilege: bool | None = None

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
        return self.cache.resolve(kind, sha256, size_bytes, policy=self.policy, fetcher=fetcher)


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


def _text_filter(value: object, name: str) -> str | None:
    if value is not None and (not isinstance(value, str) or not value):
        raise TypeError(f"{name} is a nonempty string or None.")
    return value


class DataClient:
    """Discovery and verified retrieval of curated tables, raw files and article contracts.

    ``cache`` is a :class:`~data_platform_access.cache.CacheConfig`, or a
    :class:`~data_platform_access.cache.Cache` to share. ``archive`` is the one location a
    ``canonical`` miss is read from (none by default: then a miss is ``NotInCache``), and
    ``raw_transport`` the one transport of :attr:`raw` (none by default). ``policy`` is the
    default of every call (``canonical`` unless given); a call may name another.
    ``require_least_privilege`` refuses an archive credential broader than the read-only one,
    before any request.
    """

    def __init__(
        self,
        *,
        cache: CacheConfig | Cache,
        archive: ArchiveLocation | None = None,
        raw_transport: RawTransportFactory | None = None,
        policy: Policy | str = DEFAULT_POLICY,
        require_least_privilege: bool = False,
    ) -> None:
        if isinstance(cache, CacheConfig):
            cache = Cache(cache)
        if not isinstance(cache, Cache):
            raise TypeError("A client reads through a CacheConfig or a Cache.")
        if archive is not None and not isinstance(archive, ArchiveLocation):
            raise TypeError("The archive is selected with an ArchiveLocation.")
        if type(require_least_privilege) is not bool:
            raise TypeError("require_least_privilege is a bool.")
        self._cache = cache
        self._archive = archive
        self._policy = require_supported(policy)
        self._require_least_privilege = require_least_privilege
        self._raw = RawFiles(cache, transport=raw_transport, policy=self._policy)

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
        ``DATA_PLATFORM_POLICY`` (unless ``policy`` is given); and
        ``DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE``. Empty values count as unset. Credentials
        are never read here: the R2 archive's are resolved by connectors' ``curated-read``
        role, from the same environment, when the archive is first needed. A setting that is
        missing or invalid raises data-platform-core's ``ConfigurationError``, which names it
        and never shows its value. The raw transport is selected in code only.
        """
        settings = os.environ if environ is None else environ
        chosen = policy if policy is not None else _setting(settings, POLICY_VARIABLE)
        return cls(
            cache=CacheConfig.from_env(settings),
            archive=_archive_from_env(settings, environ),
            raw_transport=raw_transport,
            policy=DEFAULT_POLICY if chosen is None else chosen,
            require_least_privilege=_flag(settings, LEAST_PRIVILEGE_VARIABLE),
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

    def _session(self, policy: Policy | str | None) -> _Session:
        return _Session(self, require_supported(self._policy if policy is None else policy))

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

    def _discover(self, session: _Session, query: str | None) -> tuple[TableEntry, ...]:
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
        catalog = DataCatalog(self._cache.root(EntryKind.CATALOGUE_V2))
        try:
            return catalog.list() if query is None else catalog.search(query)
        except (ValueError, OSError, RegistryError) as error:
            raise ResolutionError(
                f"The cached catalogues could not be read ({type(error).__name__}); a "
                "catalogue there is not one the lakehouse reads.",
                policy=session.policy,
                locations=(self._cache.location(EntryKind.CATALOGUE_V2),),
                cause=error,
            ) from error

    @staticmethod
    def _select(
        entries: tuple[TableEntry, ...],
        layer: str | None,
        source: str | None,
        column: str | None,
    ) -> tuple[DatasetVersion, ...]:
        found = (DatasetVersion.from_entry(entry) for entry in entries)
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
        first. In the lakehouse's order: the v1 catalogues, then the v2 ones, each by
        identity, and each catalogue's tables in its own order; never by date.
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

        ``query`` is matched as the lakehouse's ``DataCatalog.search`` matches it: against the
        table's whole discovery record (IDs, descriptions, columns, sources). ``filters`` are
        :meth:`list`'s ``layer``, ``source`` and ``column``.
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

        There is no "latest": choose a version and pin its ``version``. A dataset with no
        version is an empty tuple.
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
        from_cache = cached.from_cache
        return RetrievalMetadata(
            dataset_id=entry.definition.dataset_id,
            catalog_sha256=entry.catalog_sha256,
            artifact_sha256=entry.parquet_sha256,
            size_bytes=entry.size_bytes,
            policy=session.policy,
            provider_id=LOCAL_PROVIDER if from_cache else session.provider_id,
            role=ROLE,
            transport="cache" if from_cache else "archive",
            from_cache=from_cache,
            verified=True,
            least_privilege=None if from_cache else session.least_privilege,
        )

    def _table(
        self, session: _Session, dataset: str, version: str, needed: Sequence[str]
    ) -> tuple[TableEntry, CachedEntry]:
        entry = self._entry(session, dataset, version)
        self._check_columns(session, entry, needed)
        # The cache checks the pinned size against its limits before anything is fetched.
        cached = session.resolve(EntryKind.PARQUET, entry.parquet_sha256, entry.size_bytes)
        return entry, cached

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
    ) -> Retrieved[Any]:
        """Load one table at one version, verified, as ``output``.

        ``version`` is the catalogue's full SHA-256; the table must be in it. ``columns``
        projects and ``filters`` select rows (see :mod:`~data_platform_access.outputs`);
        ``output="path"`` returns the verified cache file itself and takes neither. The
        arguments, and the output's extra, are checked before anything is read; the columns
        and the size before the table is fetched.
        """
        session = self._session(policy)
        _dataset(dataset, session.policy)
        _version(version, session.policy)
        selected = outputs.check_columns(columns)
        conditions = outputs.check_filters(filters)
        chosen = outputs.check_output(output)
        if chosen == "path" and (selected or conditions):
            raise ValueError(
                "The path output is the whole verified file: it takes no columns or filters."
            )
        outputs.require(chosen)
        entry, cached = self._table(
            session, dataset, version, outputs.referenced(selected, conditions)
        )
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
    ) -> Retrieved[Iterator[Any]]:
        """Load one table at one version, verified, as an iterator of Arrow record batches.

        The whole table is verified before the first batch: the iterator converts verified
        bytes held in memory and reads nothing else.
        """
        session = self._session(policy)
        _dataset(dataset, session.policy)
        _version(version, session.policy)
        selected = outputs.check_columns(columns)
        size = outputs.check_batch_size(batch_size)
        entry, cached = self._table(session, dataset, version, selected)
        payload = _verified_bytes(
            session, EntryKind.PARQUET, cached.path, entry.parquet_sha256, entry.size_bytes
        )
        return Retrieved(
            outputs.iter_batches(payload, selected, size), self._metadata(session, entry, cached)
        )

    def _check_budget(self, session: _Session, entries: Sequence[TableEntry]) -> None:
        """Refuse, before any table is fetched, a table over the limit or a batch over budget."""
        if session.location is None:
            return
        pending: dict[str, int] = {}
        for entry in entries:
            path = self._cache.path(EntryKind.PARQUET, entry.parquet_sha256)
            if not (path.exists() or path.is_symlink()):
                pending[entry.parquet_sha256] = entry.size_bytes
        locations = session.locations(EntryKind.PARQUET)
        limit = self._cache.config.max_artifact_bytes
        for sha256, size in pending.items():
            if size > limit:
                raise PolicyRefused(
                    f"The parquet entry {sha256} is {size} bytes, over the cache's {limit}-byte "
                    "limit for parquet entries; no table was fetched.",
                    policy=session.policy,
                    locations=locations,
                )
        budget = self._cache.config.max_total_bytes
        if budget is not None and pending:
            used = self._cache.usage().size_bytes
            needed = sum(pending.values())
            if used + needed > budget:
                raise PolicyRefused(
                    f"The contract needs {needed} bytes for {len(pending)} tables, which would "
                    f"take the cache from {used} to {used + needed} bytes, over its "
                    f"{budget}-byte budget; no table was fetched. Cache.invalidate frees space.",
                    policy=session.policy,
                    locations=locations,
                )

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
        self._check_budget(session, entries)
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
