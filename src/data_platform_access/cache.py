"""The verified local cache: content-addressed entries, re-hashed on every read.

The cache has two areas, each in the key layout of the data-platform-lab cache it replaces, so
a cache the lab populated is read as it is, with no download:

* raw objects (:attr:`CacheConfig.raw_dir`) at ``sha256/<sha256>``, the registry mirror's own
  keys, as the lab's ``RawResolver`` writes them;
* curated files (:attr:`CacheConfig.curated_dir`): catalogues at ``catalog/v1/<sha256>.json``
  (model catalogues), ``catalog/v2/<sha256>.json`` (generic Silver catalogues) and
  ``catalog/v3/<sha256>.json`` (partition-set catalogues), and Parquet artifacts and shards at
  ``parquet/v1/<sha256>.parquet``, as the lab's ``DataCatalog`` and ``PartitionCatalog`` write
  them. These are also the keys of the curated archive and of the raw mirror. Placement
  catalogues (A7, :mod:`~data_platform_access.placements`) are at ``catalog/v4/<sha256>.json``.

Every rule below holds for every entry kind:

* **Every read is verified.** :meth:`Cache.lookup` re-hashes an entry each time it is read and
  checks its exact length when the pin carries one; nothing is trusted because it exists.
* **A corrupt entry fails closed.** It raises :class:`~data_platform_access.errors.
  VerificationFailed` and stays where it is: it is not deleted, fetched again or replaced.
  Only :meth:`Cache.invalidate` removes an entry. (ADR 0006 says a mismatch deletes the entry;
  the lab's code fails closed without deleting, and this cache keeps the code's behaviour.)
* **Writes are atomic.** :meth:`Cache.store` copies into a temporary file in the entry's
  directory, verifies the exact length and SHA-256, fsyncs, then hard-links the file into
  place, so no reader ever sees a partial entry and an existing entry is never overwritten.
  If another writer linked the entry first, that entry is re-verified, not trusted. A
  duplicate download is possible across processes, and harmless.
* **Limits are checked before any fetch**: the pin's size against the per-kind limit and the
  total budget of :class:`CacheConfig`.
* **One location, chosen by the policy.** :meth:`Cache.resolve` reads the cache, then - only
  under the ``canonical`` policy (or ``local``, which reads exactly as it) and only on a miss -
  opens the one :class:`Fetcher` it was given, once. After a failure it tries nothing else.
  :meth:`Cache.resolve_routed` is the same read for the router (A7), which also implements
  ``preferred`` and ``remote``: each call still opens at most the one fetcher it is given.

The cache directories must be private to the user and trusted: hashes prove integrity, not
authenticity, as in the lab.
"""

from __future__ import annotations

import hashlib
import os
import re
import sys
import tempfile
import threading
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import BinaryIO

from data_platform_access.errors import (
    AccessError,
    NotInCache,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
    sanitise,
    shown,
)
from data_platform_access.policy import Policy, require_routed, require_supported

CACHE_DIR_VARIABLE = "DATA_PLATFORM_CACHE_DIR"
"""The directory that holds ``raw/`` and ``curated/``."""
RAW_CACHE_VARIABLE = "DATA_PLATFORM_RAW_CACHE"
"""Overrides the raw area's directory, for example to reuse the lab's ``~/.cache/dpl/raw``."""
CURATED_CACHE_VARIABLE = "DATA_PLATFORM_CURATED_CACHE"
"""Overrides the curated area's directory, for example to reuse the lab's
``~/.cache/data-platform-lab/research``."""
DEFAULT_DIRECTORY = "data-platform"
"""The directory created in the user cache directory when no variable names one."""
MAX_MANIFEST_BYTES = 1024 * 1024
"""The lab's catalogue limit (``MAX_MANIFEST``), the default for catalogue entries."""
MAX_ARTIFACT_BYTES = 64 * 1024 * 1024
"""The lab's Parquet limit (``MAX_ARTIFACT``), the default for Parquet entries."""

_CHUNK = 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")


class EntryKind(StrEnum):
    """What an entry holds, which fixes its area, key and limit."""

    RAW = "raw"
    """A raw registry object: ``sha256/<sha256>`` in the raw area."""
    CATALOGUE_V1 = "catalogue-v1"
    """A model catalogue: ``catalog/v1/<sha256>.json`` in the curated area."""
    CATALOGUE_V2 = "catalogue-v2"
    """A generic Silver catalogue: ``catalog/v2/<sha256>.json``."""
    CATALOGUE_V3 = "catalogue-v3"
    """A partition-set catalogue: ``catalog/v3/<sha256>.json``."""
    CATALOGUE_V4 = "catalogue-v4"
    """A placement catalogue: ``catalog/v4/<sha256>.json`` (A7)."""
    PARQUET = "parquet"
    """A Parquet artifact or shard: ``parquet/v1/<sha256>.parquet``."""

    @property
    def curated(self) -> bool:
        """Whether the entry lives in the curated area (otherwise the raw area)."""
        return _LAYOUTS[self].curated

    def key(self, sha256: str) -> str:
        """Return the entry's key: its path below its area, and its archive or mirror key."""
        layout = _LAYOUTS[self]
        return f"{layout.directory}/{_digest(sha256)}{layout.suffix}"


@dataclass(frozen=True, slots=True)
class _Layout:
    curated: bool
    directory: str
    suffix: str
    temporary_prefix: str
    """The lab's temporary names: ``RawResolver`` uses ``NamedTemporaryFile``'s default prefix
    (``tmp``), the catalogue ``mkstemp(prefix=".research-")``; both in the entry's directory."""


_LAYOUTS = {
    EntryKind.RAW: _Layout(False, "sha256", "", "tmp"),
    EntryKind.CATALOGUE_V1: _Layout(True, "catalog/v1", ".json", ".research-"),
    EntryKind.CATALOGUE_V2: _Layout(True, "catalog/v2", ".json", ".research-"),
    EntryKind.CATALOGUE_V3: _Layout(True, "catalog/v3", ".json", ".research-"),
    EntryKind.CATALOGUE_V4: _Layout(True, "catalog/v4", ".json", ".research-"),
    EntryKind.PARQUET: _Layout(True, "parquet/v1", ".parquet", ".research-"),
}


def _digest(value: object, policy: str | None = None) -> str:
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise ResolutionError(
            f"A version is a full lowercase SHA-256 (64 hexadecimal digits), never a name such "
            f"as 'latest' or an abbreviation; got {shown(value)}.",
            policy=policy,
        )
    return value


def _setting(environ: Mapping[str, str], name: str) -> str | None:
    """Return a setting, with empty values counting as unset (as in data-platform-core)."""
    value = environ.get(name, "").strip()
    return value or None


def _user_cache_dir(environ: Mapping[str, str], home: Path, platform: str) -> Path:
    """Return the user cache directory, as platformdirs' ``user_cache_dir`` places it."""
    if platform == "win32":
        local = _setting(environ, "LOCALAPPDATA")
        return Path(local) if local else home / "AppData" / "Local"
    if platform == "darwin":
        return home / "Library" / "Caches"
    xdg = _setting(environ, "XDG_CACHE_HOME")
    return Path(xdg) if xdg and Path(xdg).is_absolute() else home / ".cache"


def _limit(value: object, name: str, *, optional: bool) -> None:
    if value is None and optional:
        return
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} is a positive integer{' or None' if optional else ''}.")


@dataclass(frozen=True, slots=True)
class CacheConfig:
    """Where the cache lives and how much it may hold."""

    raw_dir: Path
    """The raw area: ``<raw_dir>/sha256/<sha256>``."""
    curated_dir: Path
    """The curated area: ``<curated_dir>/catalog/...`` and ``<curated_dir>/parquet/v1/...``."""
    max_raw_bytes: int | None = None
    """The largest raw object stored; ``None`` stores any size a pin names."""
    max_manifest_bytes: int = MAX_MANIFEST_BYTES
    """The largest catalogue stored, and the bound on reading one whose size is not pinned."""
    max_artifact_bytes: int = MAX_ARTIFACT_BYTES
    """The largest Parquet entry stored."""
    max_total_bytes: int | None = None
    """The most both areas may hold together; a new entry beyond it is refused, nothing is
    evicted. ``None`` sets no budget."""

    def __post_init__(self) -> None:
        for name in ("raw_dir", "curated_dir"):
            if not isinstance(getattr(self, name), Path):
                raise TypeError(f"{name} is a pathlib.Path.")
        _limit(self.max_raw_bytes, "max_raw_bytes", optional=True)
        _limit(self.max_manifest_bytes, "max_manifest_bytes", optional=False)
        _limit(self.max_artifact_bytes, "max_artifact_bytes", optional=False)
        _limit(self.max_total_bytes, "max_total_bytes", optional=True)

    @classmethod
    def from_env(
        cls, environ: Mapping[str, str] | None = None, *, home: Path | None = None
    ) -> CacheConfig:
        """Locate the cache from the environment, with the default limits.

        ``DATA_PLATFORM_RAW_CACHE`` and ``DATA_PLATFORM_CURATED_CACHE`` name each area. An
        area they leave unset is ``raw/`` or ``curated/`` in ``DATA_PLATFORM_CACHE_DIR``, or
        failing that in ``data-platform`` in the user cache directory (``%LOCALAPPDATA%`` on
        Windows, ``~/Library/Caches`` on macOS, ``$XDG_CACHE_HOME`` or ``~/.cache``
        elsewhere). Empty values count as unset, and ``~`` is expanded. ``environ`` defaults
        to the process environment and ``home`` to the user's home directory.
        """
        settings = os.environ if environ is None else environ
        base_value = _setting(settings, CACHE_DIR_VARIABLE)
        if base_value is not None:
            base = Path(base_value).expanduser()
        else:
            user = _user_cache_dir(settings, Path.home() if home is None else home, sys.platform)
            base = user / DEFAULT_DIRECTORY
        raw = _setting(settings, RAW_CACHE_VARIABLE)
        curated = _setting(settings, CURATED_CACHE_VARIABLE)
        return cls(
            raw_dir=Path(raw).expanduser() if raw else base / "raw",
            curated_dir=Path(curated).expanduser() if curated else base / "curated",
        )


Opener = Callable[[], AbstractContextManager[tuple[int, BinaryIO]]]
"""Opens one object at one location: a context manager yielding its declared length and a
binary stream, as ``S3BlobStore.open_reader(key)`` of data-platform-connectors does."""


@dataclass(frozen=True, slots=True)
class Fetcher:
    """The one location a cache miss may be read from, and how to open the object there.

    ``open`` is called at most once per :meth:`Cache.resolve`, only on a miss and only under
    the ``canonical`` policy (or ``local``), so a network client it needs can be built inside
    it, lazily. ``location`` names the location in errors and results; it is sanitised here.
    """

    location: str
    open: Opener

    def __post_init__(self) -> None:
        if not isinstance(self.location, str) or not self.location.strip():
            raise ValueError("A fetcher names its location.")
        if not callable(self.open):
            raise TypeError("A fetcher's open is callable.")
        object.__setattr__(self, "location", sanitise(self.location))


@dataclass(frozen=True, slots=True)
class CachedEntry:
    """A verified entry and where :meth:`Cache.resolve` found it."""

    kind: EntryKind
    sha256: str
    size_bytes: int
    path: Path
    from_cache: bool
    """Whether the entry was already cached (otherwise it was fetched and stored now)."""
    location: str
    """``cache <directory>``, or the fetcher's location."""


@dataclass(frozen=True, slots=True)
class CacheStats:
    """Counts since the :class:`Cache` was created."""

    hits: int = 0
    """Lookups that found a verified entry."""
    misses: int = 0
    """Lookups that found no entry."""
    bytes_fetched: int = 0
    """Bytes copied into the cache from a location."""

    def describe(self) -> dict[str, int]:
        """Return the counts as a JSON-ready dictionary."""
        return {"hits": self.hits, "misses": self.misses, "bytes_fetched": self.bytes_fetched}


@dataclass(frozen=True, slots=True)
class KindUsage:
    """The entries of one kind."""

    kind: EntryKind
    directory: Path
    entries: int
    size_bytes: int


@dataclass(frozen=True, slots=True)
class CacheUsage:
    """What the cache's directories hold, counted without reading any file.

    Temporary files are interrupted writes (by access or by the lab): never entries, and safe
    to delete when no write is running. Other files in the entry directories are not the
    cache's; they are counted, never touched.
    """

    kinds: tuple[KindUsage, ...]
    temporary_files: int
    temporary_bytes: int
    other_files: int
    other_bytes: int

    @property
    def entries(self) -> int:
        """The number of entries of every kind."""
        return sum(item.entries for item in self.kinds)

    @property
    def size_bytes(self) -> int:
        """Every byte in the entry directories: entries, temporary and other files."""
        entry_bytes = sum(item.size_bytes for item in self.kinds)
        return entry_bytes + self.temporary_bytes + self.other_bytes

    def describe(self) -> dict[str, object]:
        """Return the usage as a JSON-ready dictionary."""
        return {
            "entries": self.entries,
            "size_bytes": self.size_bytes,
            "kinds": [
                {
                    "kind": item.kind.value,
                    "directory": str(item.directory),
                    "entries": item.entries,
                    "size_bytes": item.size_bytes,
                }
                for item in self.kinds
            ],
            "temporary_files": self.temporary_files,
            "temporary_bytes": self.temporary_bytes,
            "other_files": self.other_files,
            "other_bytes": self.other_bytes,
        }


class EntryStatus(StrEnum):
    """The outcome of re-hashing one entry."""

    VERIFIED = "verified"
    CORRUPT = "corrupt"
    """Its bytes do not hash to its name."""
    NOT_A_FILE = "not-a-file"
    """A symbolic link, a directory or anything else that is not a regular file."""


@dataclass(frozen=True, slots=True)
class EntryCheck:
    """One entry as :meth:`Cache.verify` found it."""

    kind: EntryKind
    sha256: str
    path: Path
    status: EntryStatus


@dataclass(frozen=True, slots=True)
class CacheReport:
    """Every entry re-hashed, with the files that are not entries. Nothing was changed."""

    entries: tuple[EntryCheck, ...]
    temporary: tuple[Path, ...]
    other: tuple[Path, ...]

    @property
    def failures(self) -> tuple[EntryCheck, ...]:
        """The entries that did not verify."""
        return tuple(item for item in self.entries if item.status is not EntryStatus.VERIFIED)

    @property
    def ok(self) -> bool:
        """Whether every entry verified."""
        return not self.failures

    def describe(self) -> dict[str, object]:
        """Return the report as a JSON-ready dictionary."""
        return {
            "ok": self.ok,
            "entries": [
                {
                    "kind": item.kind.value,
                    "sha256": item.sha256,
                    "path": str(item.path),
                    "status": item.status.value,
                }
                for item in self.entries
            ],
            "temporary": [str(path) for path in self.temporary],
            "other": [str(path) for path in self.other],
        }


def _hash(
    stream: BinaryIO, limit: int | None, write: Callable[[bytes], object] | None = None
) -> tuple[int, str] | None:
    """Return the length and SHA-256 of at most ``limit`` bytes, or ``None`` if there are more.

    Reads in bounded chunks and passes each to ``write``; reads one byte past ``limit`` to
    detect a longer stream.
    """
    digest = hashlib.sha256()
    total = 0
    while limit is None or total < limit:
        wanted = _CHUNK if limit is None else min(_CHUNK, limit - total)
        chunk = stream.read(wanted)
        if not chunk:
            break
        if len(chunk) > wanted:
            return None
        digest.update(chunk)
        if write is not None:
            write(chunk)
        total += len(chunk)
    if limit is not None and total == limit and stream.read(1):
        return None
    return total, digest.hexdigest()


class Cache:
    """The verified, content-addressed cache of raw objects and curated files."""

    def __init__(self, config: CacheConfig) -> None:
        """Use the directories ``config`` names; nothing is created until an entry is stored."""
        if not isinstance(config, CacheConfig):
            raise TypeError("A cache is configured with a CacheConfig.")
        self.config = config
        self._roots = {
            False: config.raw_dir.expanduser().resolve(),
            True: config.curated_dir.expanduser().resolve(),
        }
        self._lock = threading.Lock()
        self._stats = CacheStats()

    @classmethod
    def from_env(
        cls, environ: Mapping[str, str] | None = None, *, home: Path | None = None
    ) -> Cache:
        """Return the cache :meth:`CacheConfig.from_env` locates."""
        return cls(CacheConfig.from_env(environ, home=home))

    @property
    def stats(self) -> CacheStats:
        """Hits, misses and bytes fetched since the cache was created."""
        with self._lock:
            return self._stats

    def _count(self, *, hits: int = 0, misses: int = 0, fetched: int = 0) -> None:
        with self._lock:
            current = self._stats
            self._stats = CacheStats(
                current.hits + hits, current.misses + misses, current.bytes_fetched + fetched
            )

    def root(self, kind: EntryKind | str) -> Path:
        """Return the resolved directory of ``kind``'s area."""
        return self._roots[EntryKind(kind).curated]

    def location(self, kind: EntryKind | str) -> str:
        """Name the cache area of ``kind`` as errors and results do: ``cache <directory>``."""
        return f"cache {self.root(kind)}"

    def path(self, kind: EntryKind | str, sha256: str) -> Path:
        """Return where the entry ``sha256`` of ``kind`` lives, whether or not it exists.

        Only the directories above the entry are resolved: a directory that leads outside the
        area is refused here, while the entry itself is not followed, so a symbolic link in its
        place fails verification as not a regular file and ``invalidate`` can still remove it.
        """
        kind = EntryKind(kind)
        root = self.root(kind)
        path = root / kind.key(sha256)
        if not path.parent.resolve().is_relative_to(root):
            raise VerificationFailed(
                f"The {kind.value} entry {sha256} resolves outside its cache directory.",
                locations=(self.location(kind),),
            )
        return path

    def _limit(self, kind: EntryKind) -> int | None:
        if kind is EntryKind.RAW:
            return self.config.max_raw_bytes
        if kind is EntryKind.PARQUET:
            return self.config.max_artifact_bytes
        return self.config.max_manifest_bytes

    def _identity(
        self,
        kind: EntryKind | str,
        sha256: str,
        size_bytes: int | None,
        *,
        policy: str | None,
        sized: bool = False,
    ) -> EntryKind:
        kind = EntryKind(kind)
        _digest(sha256, policy)
        if size_bytes is None:
            if sized or kind in (EntryKind.RAW, EntryKind.PARQUET):
                raise ResolutionError(
                    f"A {kind.value} entry is read with the size its pin names.", policy=policy
                )
        elif type(size_bytes) is not int or size_bytes < 0:
            raise ResolutionError(
                f"A pinned size is a nonnegative integer; got {shown(size_bytes)}.", policy=policy
            )
        return kind

    def _verify_entry(
        self, path: Path, kind: EntryKind, sha256: str, size_bytes: int | None, policy: str | None
    ) -> int:
        """Re-hash an existing entry; return its length or raise, leaving it in place."""
        where = (self.location(kind),)
        kept = "It is left in place, not fetched again; only Cache.invalidate removes it."
        if path.is_symlink() or not path.is_file():
            raise VerificationFailed(
                f"The cached {kind.value} entry {sha256} is not a regular file. {kept}",
                policy=policy,
                locations=where,
            )
        limit = size_bytes if size_bytes is not None else self._limit(kind)
        with path.open("rb") as stream:
            outcome = _hash(stream, limit)
        if (
            outcome is None
            or outcome[1] != sha256
            or (size_bytes is not None and outcome[0] != size_bytes)
        ):
            raise VerificationFailed(
                f"The cached {kind.value} entry {sha256} does not match its SHA-256 or pinned "
                f"size. {kept}",
                policy=policy,
                locations=where,
            )
        return outcome[0]

    def _find(
        self, kind: EntryKind, sha256: str, size_bytes: int | None, policy: str | None
    ) -> tuple[Path, int] | None:
        path = self.path(kind, sha256)
        if not (path.exists() or path.is_symlink()):
            self._count(misses=1)
            return None
        size = self._verify_entry(path, kind, sha256, size_bytes, policy)
        self._count(hits=1)
        return path, size

    def lookup(
        self,
        kind: EntryKind | str,
        sha256: str,
        size_bytes: int | None = None,
        *,
        policy: Policy | None = None,
    ) -> Path | None:
        """Return the verified entry's path, or ``None`` when there is no entry.

        The entry is re-hashed now; with ``size_bytes`` its exact length is checked as well.
        Raw and Parquet entries need the size their pin names; a catalogue, whose identity is
        its SHA-256, is read up to the catalogue limit. An entry that does not verify raises
        :class:`~data_platform_access.errors.VerificationFailed` and is left in place.
        ``policy`` only names the policy in errors.
        """
        kind = self._identity(kind, sha256, size_bytes, policy=policy)
        found = self._find(kind, sha256, size_bytes, policy)
        return None if found is None else found[0]

    def _check_limits(
        self,
        kind: EntryKind,
        sha256: str,
        size_bytes: int,
        policy: str | None,
        locations: tuple[str, ...],
    ) -> None:
        limit = self._limit(kind)
        if limit is not None and size_bytes > limit:
            raise PolicyRefused(
                f"The {kind.value} entry {sha256} is {size_bytes} bytes, over the cache's "
                f"{limit}-byte limit for {kind.value} entries; nothing was fetched.",
                policy=policy,
                locations=locations,
            )
        budget = self.config.max_total_bytes
        if budget is not None:
            used = self.usage().size_bytes
            if used + size_bytes > budget:
                raise PolicyRefused(
                    f"Storing the {kind.value} entry {sha256} ({size_bytes} bytes) would take the "
                    f"cache from {used} to {used + size_bytes} bytes, over its {budget}-byte "
                    "budget; nothing was fetched. Cache.invalidate frees space.",
                    policy=policy,
                    locations=locations,
                )

    def _write(
        self,
        kind: EntryKind,
        sha256: str,
        size_bytes: int,
        stream: BinaryIO,
        policy: str | None,
        locations: tuple[str, ...],
    ) -> Path:
        target = self.path(kind, sha256)
        target.parent.mkdir(parents=True, exist_ok=True)
        descriptor, name = tempfile.mkstemp(
            prefix=_LAYOUTS[kind].temporary_prefix, dir=target.parent
        )
        temporary = Path(name)
        try:
            with os.fdopen(descriptor, "wb") as output:
                outcome = _hash(stream, size_bytes, output.write)
                if outcome is None or outcome != (size_bytes, sha256):
                    raise VerificationFailed(
                        f"The bytes read for the {kind.value} entry {sha256} do not match its "
                        "SHA-256 or pinned size; nothing was stored.",
                        policy=policy,
                        locations=locations,
                    )
                output.flush()
                os.fsync(output.fileno())
            self._count(fetched=size_bytes)
            try:
                # A hard link publishes the verified file atomically and never overwrites.
                os.link(temporary, target)
            except FileExistsError:
                # Another writer published first: re-verify its entry, never trust it.
                self._verify_entry(target, kind, sha256, size_bytes, policy)
            return target
        finally:
            temporary.unlink(missing_ok=True)

    def store(
        self,
        kind: EntryKind | str,
        sha256: str,
        size_bytes: int,
        stream: BinaryIO,
        *,
        policy: Policy | None = None,
        location: str | None = None,
    ) -> Path:
        """Store exactly ``size_bytes`` from ``stream`` as the entry ``sha256``; return its path.

        The limits are checked before anything is read. The bytes go to a temporary file in
        the entry's directory and are hard-linked into place only after their length and
        SHA-256 match and the file is fsynced; a mismatch raises :class:`~data_platform_access.
        errors.VerificationFailed` and stores nothing. If the entry already exists, it is
        re-verified, not replaced. ``policy`` and ``location`` (where ``stream`` comes from)
        only name the policy and the location in errors.
        """
        kind = self._identity(kind, sha256, size_bytes, policy=policy, sized=True)
        locations = (self.location(kind),) if location is None else (location,)
        self._check_limits(kind, sha256, size_bytes, policy, locations)
        return self._write(kind, sha256, size_bytes, stream, policy, locations)

    def resolve(
        self,
        kind: EntryKind | str,
        sha256: str,
        size_bytes: int | None = None,
        *,
        policy: Policy | str,
        fetcher: Fetcher | None = None,
    ) -> CachedEntry:
        """Return the verified entry, read from the cache or fetched from one location.

        The policy is checked first: an unknown name raises :class:`~data_platform_access.
        errors.PolicyRefused`, a policy this version does not implement :class:`~data_platform_
        access.errors.PolicyNotSupported`, even when the entry is cached. Then the cache is
        read (see :meth:`lookup`); a corrupt entry raises and is never fetched again. On a miss:

        * under ``offline``, :class:`~data_platform_access.errors.NotInCache`; ``fetcher`` is
          never opened;
        * under ``canonical`` (and ``local``), the limits are checked against the pinned
          size, then ``fetcher`` is opened once, its declared length is checked against the pin
          and the limits before the body is read, and the bytes are stored as :meth:`store`
          does. A failure to open or read raises :class:`~data_platform_access.errors.
          ResolutionError` with the original exception as ``__cause__``; no other location is
          tried.
        """
        return self._resolve(kind, sha256, size_bytes, require_supported(policy), fetcher)

    def resolve_routed(
        self,
        kind: EntryKind | str,
        sha256: str,
        size_bytes: int | None = None,
        *,
        policy: Policy | str,
        fetcher: Fetcher | None = None,
    ) -> CachedEntry:
        """Return the verified entry as :meth:`resolve` does, for the router's policies.

        The router (A7) reads a placement catalogue's tables under ``offline``, ``canonical``,
        ``local``, ``preferred`` or ``remote``; ``hybrid`` raises :class:`~data_platform_access.
        errors.PolicyNotSupported`. The rules are :meth:`resolve`'s: the cache first, a
        corrupt entry failing closed, and on a miss nothing under ``offline``, otherwise
        ``fetcher`` opened once after the limits are checked. Which location ``fetcher`` reads,
        and whether another may be tried after it failed, is the router's decision; this call
        tries nothing else.
        """
        return self._resolve(kind, sha256, size_bytes, require_routed(policy), fetcher)

    def _resolve(
        self,
        kind: EntryKind | str,
        sha256: str,
        size_bytes: int | None,
        selected: Policy,
        fetcher: Fetcher | None,
    ) -> CachedEntry:
        kind = self._identity(kind, sha256, size_bytes, policy=selected)
        cache_location = self.location(kind)
        found = self._find(kind, sha256, size_bytes, selected)
        if found is not None:
            return CachedEntry(kind, sha256, found[1], found[0], True, cache_location)
        if selected is Policy.OFFLINE:
            raise NotInCache(
                f"The {kind.value} entry {sha256} is not in the cache, and the offline policy "
                "reads nothing else.",
                policy=selected,
                locations=(cache_location,),
            )
        if fetcher is None:
            raise NotInCache(
                f"The {kind.value} entry {sha256} is not in the cache, and no location was "
                "given to read it from.",
                policy=selected,
                locations=(cache_location,),
            )
        locations = (cache_location, fetcher.location)
        if size_bytes is not None:
            self._check_limits(kind, sha256, size_bytes, selected, locations)
        try:
            with fetcher.open() as (declared, stream):
                if type(declared) is not int or declared < 0:
                    raise ResolutionError(
                        f"{fetcher.location} declared no valid length for the {kind.value} "
                        f"entry {sha256}.",
                        policy=selected,
                        locations=locations,
                    )
                if size_bytes is not None and declared != size_bytes:
                    raise VerificationFailed(
                        f"{fetcher.location} declares {declared} bytes for the {kind.value} "
                        f"entry {sha256}, whose pin names {size_bytes}; nothing was stored.",
                        policy=selected,
                        locations=locations,
                    )
                self._check_limits(kind, sha256, declared, selected, locations)
                path = self._write(kind, sha256, declared, stream, selected, locations)
        except AccessError:
            raise
        except Exception as error:
            raise ResolutionError(
                f"Reading the {kind.value} entry {sha256} from {fetcher.location} failed "
                f"({type(error).__name__}); no other location is tried.",
                policy=selected,
                locations=locations,
                cause=error,
            ) from error
        return CachedEntry(kind, sha256, declared, path, False, fetcher.location)

    def _scan(self) -> tuple[list[tuple[EntryKind, Path]], list[Path], list[Path]]:
        """List entries, temporary files and other files in the entry directories."""
        entries: list[tuple[EntryKind, Path]] = []
        temporary: list[Path] = []
        other: list[Path] = []
        for kind in EntryKind:
            layout = _LAYOUTS[kind]
            directory = self.root(kind) / layout.directory
            if not directory.is_dir():
                continue
            for path in sorted(directory.iterdir()):
                name = path.name
                stem = name[: -len(layout.suffix)] if layout.suffix else name
                if name.endswith(layout.suffix) and _SHA256.fullmatch(stem):
                    entries.append((kind, path))
                elif name.startswith(layout.temporary_prefix) and path.is_file():
                    temporary.append(path)
                else:
                    other.append(path)
        return entries, temporary, other

    @staticmethod
    def _size(path: Path) -> int:
        return path.lstat().st_size if path.is_symlink() or path.is_file() else 0

    def usage(self) -> CacheUsage:
        """Count the entries of each kind and their bytes, and the files that are not entries."""
        entries, temporary, other = self._scan()
        kinds = tuple(
            KindUsage(
                kind,
                self.root(kind) / _LAYOUTS[kind].directory,
                sum(1 for found, _ in entries if found is kind),
                sum(self._size(path) for found, path in entries if found is kind),
            )
            for kind in EntryKind
        )
        return CacheUsage(
            kinds,
            len(temporary),
            sum(self._size(path) for path in temporary),
            len(other),
            sum(self._size(path) for path in other),
        )

    def verify(self) -> CacheReport:
        """Re-hash every entry and report; nothing is repaired, deleted or fetched.

        Each entry is checked against its name, with no size limit. Temporary and other files
        are listed, not checked.
        """
        entries, temporary, other = self._scan()
        checks: list[EntryCheck] = []
        for kind, path in entries:
            name = path.name
            sha256 = name[: len(name) - len(_LAYOUTS[kind].suffix)]
            if path.is_symlink() or not path.is_file():
                status = EntryStatus.NOT_A_FILE
            else:
                with path.open("rb") as stream:
                    outcome = _hash(stream, None)
                verified = outcome is not None and outcome[1] == sha256
                status = EntryStatus.VERIFIED if verified else EntryStatus.CORRUPT
            checks.append(EntryCheck(kind, sha256, path, status))
        return CacheReport(tuple(checks), tuple(temporary), tuple(other))

    def invalidate(self, sha256: str) -> bool:
        """Remove every entry named ``sha256``, of any kind; return whether one was removed.

        This is the only operation that removes an entry, corrupt or not.
        """
        _digest(sha256)
        removed = False
        for kind in EntryKind:
            path = self.path(kind, sha256)
            if path.is_symlink() or path.exists():
                path.unlink()
                removed = True
        return removed
