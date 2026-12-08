"""Raw registry files by SHA-256, and pinned raw contracts materialised into a workspace.

:class:`RawFiles` reads raw files through the verified cache (its raw area, keyed
``sha256/<sha256>`` as the lab's raw cache is) and, on a miss, through the one transport the
caller selected, never another:

* the public registry at pinned commits (:meth:`RawTransportFactory.registry`), a
  :class:`~data_platform_access.transports.registry.RegistryTransport` that reads each file from
  the one URL its contract pins; or
* the private raw mirror (:meth:`RawTransportFactory.mirror`), opened by the lakehouse's
  ``raw.cli.open_registry_mirror`` with the ``raw-mirror-read`` role and its read-only key pair.

:meth:`RawFiles.materialise` reads each contract with ``contracts.raw.read_raw_contract`` and
runs ``contracts.raw.resolve_raw_contracts`` over an adapter with the shape of the lakehouse's
``RawResolver`` (``cache_root``, and ``resolve(pin)`` giving ``path`` and ``transport``), so the
report is the lab's. A file's transport there is ``workspace`` or ``cache``, as in the lab,
``r2`` for the mirror (the name under which the lab's report counts mirror downloads) or
``registry`` for the public registry, so that
:func:`~data_platform_access.transports.registry.registry_downloads` of the report is the number
of files read from the registry.

The rules, for both methods:

* **One policy per call.** ``offline`` reads the cache only: a miss is
  :class:`~data_platform_access.errors.NotInCache`, and no transport is ever built.
  ``canonical`` reads the cache, then the selected transport, which is built only on a miss and
  at most once per call; with no transport selected a miss is ``NotInCache``. ``local`` reads
  exactly as ``canonical``. Every other policy is :class:`~data_platform_access.errors.
  PolicyNotSupported`, never lowered.
* **Contracts are checked before any request.** Every contract is read and validated first.
  ``contracts.raw`` keeps only a file's decoded registry path, so each file's ``url`` is read
  again from the same contract bytes and given to
  :meth:`~data_platform_access.transports.registry.RegistryLocation.from_url`, which is
  stricter: a URL it refuses, or one that names another commit or path than the contract, fails
  the batch, whatever the transport and the policy. Nothing is normalised. Then the batch's
  destinations are checked and existing workspace files verified, as ``resolve_raw_contracts``
  does before it resolves anything.
* **Limits before any fetch.** The size of every object to fetch is checked against the
  cache's raw limit, and their total against its budget, before the first request.
* **Nothing partial is published.** Every object the batch needs is verified into the cache
  first, existing entries before any request; only then is anything copied into the workspace.
  The first failure stops the batch: nothing else is tried and nothing is published. Objects
  verified before the failure stay in the cache, which holds only verified bytes.
* **Every byte is verified**: by the cache when it stores or reads an entry, and again by
  ``resolve_raw_contracts`` as it copies each file into the workspace, where an existing file is
  re-verified, never trusted. A corrupt cache entry fails closed and stays where it is.
* **Evidence.** Every result carries :class:`~data_platform_access.result.RetrievalMetadata`:
  transport ``cache``, ``registry`` or ``mirror``, ``from_cache`` set, ``verified`` true.

By default each contract's files go to its own ``target``. With a :class:`ProjectLayout`,
:meth:`RawFiles.materialise` places every file of every contract in one project's layout instead,
so a project can read a contract whose ``target`` names another project. Only destinations move:
the contracts are read, checked and reported as they are, and a file's destination is rebased
after its contract passed every check and before anything is requested or written. A local alias,
a destination outside the workspace and two pins at one destination are refused there; then the
batch runs as without a layout, so the rules above hold unchanged.

Every error is an :class:`~data_platform_access.errors.AccessError`. One that wraps the
lakehouse's, the contract module's or a transport's exception keeps it as ``__cause__`` and names
only its type.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import BinaryIO, Literal, cast

from data_platform_connectors.object_storage.r2 import PROVIDER as R2_PROVIDER
from data_platform_connectors.object_storage.roles import StorageRole
from data_platform_lakehouse.raw.cli import open_registry_mirror
from data_platform_lakehouse.raw.mirror import RawMirror, RawPin, RawResolver, ResolvedRaw

from data_platform_access.cache import Cache, CachedEntry, EntryKind, Fetcher
from data_platform_access.contracts.raw import (
    ContractFile,
    RawContract,
    read_raw_contract,
    resolve_raw_contracts,
)
from data_platform_access.errors import (
    AccessError,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
    shown,
)
from data_platform_access.policy import CANONICAL_READS, Policy, require_supported
from data_platform_access.result import RetrievalMetadata, Retrieved, Transport
from data_platform_access.transports.registry import (
    BASE_URL,
    DEFAULT_ATTEMPTS,
    DEFAULT_TIMEOUT,
    Opener,
    RegistryFile,
    RegistryLocation,
    RegistryRefused,
    RegistryTransport,
    RegistryVerificationError,
)

TransportName = Literal["registry", "mirror"]
"""A selectable raw transport, as retrieval metadata names it."""
TransportBuilder = Callable[[tuple[RegistryFile, ...]], RawMirror]
"""Builds a transport from the registry files of the call, in contract order; a transport
yields ``(length, stream)`` for ``open_reader("sha256/<digest>")``, as the raw mirrors do."""

WORKSPACE_LABEL = "workspace"
"""A report's transport for a file already in the workspace, verified and reused."""
CACHE_LABEL = "cache"
"""A report's transport for a file copied from the verified cache."""
MIRROR_LABEL = "r2"
"""A report's transport for a file read from the mirror: the lakehouse resolver's name, which
the report counts as ``r2_downloads``."""
REGISTRY_LABEL = "registry"
"""A report's transport for a file read from the public registry."""
REGISTRY_PROVIDER = "github"
"""The provider of the public registry, which is read from ``raw.githubusercontent.com``."""
CACHE_PROVIDER = "local"
"""The provider of a cache hit, as for every cached retrieval."""
WORKSPACE_PROVIDER = "workspace"
"""The provider of a file reused from the workspace: read there, verified, with no fetch."""

_CONTRACT_BYTES = 4 * 1024 * 1024
"""The size within which ``contracts.raw`` reads a contract."""
_PROJECT = re.compile(r"[A-Za-z0-9._-]+")
"""The characters of a project layout's project, one path segment."""
_DEVICE = re.compile(r"CON|PRN|AUX|NUL|(?:COM|LPT)[1-9]", re.IGNORECASE)
"""A Windows device name, which a path segment may not be, with or without an extension."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RawTransportFactory:
    """The one raw transport a caller selected, and how to build it on a cache miss.

    Make one with :meth:`registry` or :meth:`mirror`. ``build`` is called with the registry
    files of the call (every file of the contracts being materialised, in their order) at most
    once per call of :class:`RawFiles`, and only on a miss under the ``canonical`` policy, so a
    network client it needs is created lazily. ``name`` is the transport retrieval metadata
    records, ``provider_id`` its provider, and ``least_privilege`` whether it reads with a
    read-only credential (``None`` when it uses none).
    """

    name: TransportName
    build: TransportBuilder
    provider_id: str
    least_privilege: bool | None

    def __post_init__(self) -> None:
        if self.name not in ("registry", "mirror"):
            raise ValueError("A raw transport is the registry or the mirror.")
        if not callable(self.build):
            raise TypeError("A raw transport factory's build is callable.")

    @classmethod
    def registry(
        cls,
        *,
        opener: Opener | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        attempts: int = DEFAULT_ATTEMPTS,
        sleep: Callable[[float], None] = time.sleep,
    ) -> RawTransportFactory:
        """Select the public registry: each file is read from the one URL its contract pins.

        The arguments are :class:`~data_platform_access.transports.registry.RegistryTransport`'s
        and are checked when it is built. The registry serves files by URL, so it reads only
        files that a materialised contract names: :meth:`RawFiles.resolve`, which has a SHA-256
        alone, refuses a miss rather than guess a location.
        """

        def build(files: tuple[RegistryFile, ...]) -> RawMirror:
            return RegistryTransport(
                files, opener=opener, timeout=timeout, attempts=attempts, sleep=sleep
            )

        return cls(
            name="registry", build=build, provider_id=REGISTRY_PROVIDER, least_privilege=None
        )

    @classmethod
    def mirror(
        cls,
        *,
        settings: Mapping[str, str] | None = None,
        bucket: str | None = None,
        endpoint: str | None = None,
        root: Path | None = None,
    ) -> RawTransportFactory:
        """Select the private raw mirror, read with the ``raw-mirror-read`` role.

        It is opened by the lakehouse's ``raw.cli.open_registry_mirror`` from ``settings``
        (the process environment when ``None``, read when the mirror is built), with the
        ``DPL_MIRROR_*`` settings and their read-only key pair only: the legacy ``AWS_*`` pair,
        a broader credential, is refused. ``bucket`` and ``endpoint`` override the settings, and
        ``root`` names a directory of settings files, as in the lakehouse.
        """

        def build(files: tuple[RegistryFile, ...]) -> RawMirror:
            environ = os.environ if settings is None else settings
            return open_registry_mirror(
                bucket, endpoint, environ, root=root, allow_legacy_credentials=False
            )

        return cls(name="mirror", build=build, provider_id=R2_PROVIDER, least_privilege=True)

    @property
    def label(self) -> str:
        """The transport's name in a materialisation report: ``registry`` or ``r2``."""
        return REGISTRY_LABEL if self.name == "registry" else MIRROR_LABEL

    @property
    def location(self) -> str:
        """How errors name the transport; it holds no setting value."""
        if self.name == "registry":
            return f"registry {BASE_URL}"
        return f"mirror ({StorageRole.RAW_MIRROR_READ.value} role)"


@dataclass(frozen=True, slots=True)
class ProjectLayout:
    """One research project's layout, where :meth:`RawFiles.materialise` places every file.

    A file goes to ``<project>/data/<dataset>/<relative>`` in the workspace, or to
    ``<project>/data/<name>`` when ``flat``, where ``<relative>`` is its registry path below
    ``datasets/<dataset>`` and ``<name>`` that path's last segment. Each contract's ``target`` is
    ignored, so a project can read a shared contract whose target names another project. Only
    destinations move: the datasets, pins, sizes and registry paths are the contracts', and so is
    every rule of the materialisation.

    ``project`` is one path segment that POSIX and Windows both keep as given: ASCII letters,
    digits, ``-``, ``_`` and ``.``, not ending in ``.`` (so neither ``.`` nor ``..``), and not a
    Windows device name, with or without an extension. Another value is
    :class:`~data_platform_access.errors.ResolutionError`, which does not repeat it.
    """

    project: str
    flat: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.project, str):
            raise TypeError("A project layout's project is a string.")
        if not isinstance(self.flat, bool):
            raise TypeError("A project layout's flat is True or False.")
        if _unsafe_project(self.project):
            raise ResolutionError(
                "A project layout's project is one path segment that POSIX and Windows both "
                "keep as given: ASCII letters, digits, '-', '_' and '.', not ending in '.', and "
                "not a Windows device name, with or without an extension. The layout is "
                "refused; nothing was read."
            )


def _unsafe_project(project: str) -> bool:
    """Whether ``project`` is not one path segment that POSIX and Windows both keep as given.

    Its characters are ASCII letters, digits, ``-``, ``_`` and ``.``, which leaves out control
    characters, spaces and ``\\:*?"<>|``. On top of that, the segment rules of ``contracts.raw``:
    no trailing ``.`` or space (Windows drops them, which would move the files to another folder;
    ``.`` and ``..`` end in ``.``), and no Windows device name (``CON``, ``PRN``, ``AUX``,
    ``NUL``, ``COM1`` to ``COM9``, ``LPT1`` to ``LPT9``), with or without an extension, in any
    case.
    """
    return (
        _PROJECT.fullmatch(project) is None
        or project.endswith((".", " "))
        or _DEVICE.fullmatch(project.split(".", 1)[0]) is not None
    )


def _escapes(destination: PurePosixPath) -> bool:
    """Whether a destination could leave the workspace: absolute, on a drive, or with ``..``."""
    return (
        destination.is_absolute()
        or PureWindowsPath(destination.as_posix()).anchor != ""
        or any(part == ".." or ":" in part or "\\" in part for part in destination.parts)
    )


def _rebase(
    layout: ProjectLayout,
    paths: Sequence[Path],
    contracts: Sequence[RawContract],
    policy: Policy,
) -> tuple[RawContract, ...]:
    """Every contract with its files' destinations in ``layout``, and nothing else changed.

    Refused, before anything is requested or written: a local alias (a destination that does
    not end with the file's registry path below its dataset), a destination that would leave the
    workspace, and two files at one destination, compared without case, with different pins or
    spellings.
    """
    placed: dict[str, tuple[str, PurePosixPath, RawPin]] = {}
    rebased: list[RawContract] = []
    for index, (path, contract) in enumerate(zip(paths, contracts, strict=True), 1):
        prefix = PurePosixPath("datasets", contract.dataset)
        files: list[ContractFile] = []
        for number, item in enumerate(contract.files, 1):
            where = f"contract {index} ({shown(path.name)}), file {number}"
            name = f"Raw {where}"
            relative = (
                item.source_path.relative_to(prefix)
                if item.source_path.is_relative_to(prefix)
                else None
            )
            if (
                relative is None
                or not relative.parts
                or item.destination.parts[-len(relative.parts) :] != relative.parts
            ):
                raise ResolutionError(
                    f"{name}: its local path is not its registry path below its dataset, so "
                    "it is a local alias, which a project layout does not place: an alias "
                    "needs an explicit, reviewed mapping, which is not supported. The batch is "
                    "refused; nothing was fetched or written.",
                    policy=policy,
                )
            destination = PurePosixPath(layout.project, "data")
            if layout.flat:
                destination /= relative.name
            else:
                destination = destination / contract.dataset / relative
            if _escapes(destination):
                raise ResolutionError(
                    f"{name}: its destination in the project layout would leave the workspace "
                    "(an absolute path, a drive or '..'). The batch is refused; nothing was "
                    "fetched or written.",
                    policy=policy,
                )
            key = destination.as_posix().casefold()
            first, spelling, pin = placed.setdefault(key, (where, destination, item.pin))
            if spelling != destination or pin != item.pin:
                raise ResolutionError(
                    f"{name}: its destination in the project layout is the destination of raw "
                    f"{first}, compared without case, with another pin or spelling"
                    + (" (a flat layout keeps only each file's name)" if layout.flat else "")
                    + ". The batch is refused; nothing was fetched or written.",
                    policy=policy,
                )
            files.append(replace(item, destination=destination))
        rebased.append(replace(contract, files=tuple(files)))
    return tuple(rebased)


class _Session:
    """One call's reads: the cache, then the selected transport, built at most once."""

    def __init__(
        self,
        cache: Cache,
        transport: RawTransportFactory | None,
        policy: Policy,
        files: tuple[RegistryFile, ...] | None,
    ) -> None:
        self.cache = cache
        self.transport = transport
        self.policy = policy
        self._files = files
        """The registry files of the call, or ``None`` when only a SHA-256 is known."""
        self._built: RawMirror | None = None

    def _transport(self) -> RawMirror:
        transport = self.transport
        assert transport is not None  # a fetcher exists only with a transport
        if self._built is None:
            if self._files is None and transport.name == "registry":
                raise ResolutionError(
                    "The public registry serves a file from the URL its contract pins, and a "
                    "SHA-256 alone names none; materialise the contract that pins it, or select "
                    "the mirror. Nothing was requested.",
                    policy=self.policy,
                    locations=(self.cache.location(EntryKind.RAW), transport.location),
                )
            self._built = transport.build(self._files or ())
        return self._built

    @contextmanager
    def _open(self, sha256: str) -> Iterator[tuple[int, BinaryIO]]:
        transport = self._transport()
        try:
            with transport.open_reader(EntryKind.RAW.key(sha256)) as (length, stream):
                yield length, stream
        except RegistryVerificationError as error:
            assert self.transport is not None
            raise VerificationFailed(
                f"The registry served other bytes or another length than the pin of the raw "
                f"entry {sha256} names; nothing was stored, and no other location is tried.",
                policy=self.policy,
                locations=(self.cache.location(EntryKind.RAW), self.transport.location),
                cause=error,
            ) from error
        except Exception as error:
            # The mirror's S3 adapter reports any error raised while its stream is open as its
            # own StorageError, the cache's verification of the bytes it read among them: that
            # error, an AccessError the cache raised, is raised as it was.
            context = error.__context__
            if isinstance(context, AccessError) and not isinstance(error, AccessError):
                raise context from None
            raise

    def fetch(self, sha256: str, size_bytes: int) -> CachedEntry:
        """Resolve one entry: the cache, then the transport on a miss under ``canonical``."""
        fetcher = None
        if self.policy in CANONICAL_READS and self.transport is not None:
            fetcher = Fetcher(self.transport.location, lambda: self._open(sha256))
        return self.cache.resolve(
            EntryKind.RAW, sha256, size_bytes, policy=self.policy, fetcher=fetcher
        )

    def _present(self, pin: RawPin) -> bool:
        path = self.cache.path(EntryKind.RAW, pin.sha256)
        return path.exists() or path.is_symlink()

    def _check_limits(self, missing: Sequence[RawPin]) -> None:
        """Refuse, before any request, an object over the raw limit or a batch over budget."""
        assert self.transport is not None
        locations = (self.cache.location(EntryKind.RAW), self.transport.location)
        limit = self.cache.config.max_raw_bytes
        for pin in missing:
            if limit is not None and pin.size_bytes > limit:
                raise PolicyRefused(
                    f"The raw entry {pin.sha256} is {pin.size_bytes} bytes, over the cache's "
                    f"{limit}-byte limit for raw entries; nothing was fetched.",
                    policy=self.policy,
                    locations=locations,
                )
        budget = self.cache.config.max_total_bytes
        if budget is not None and missing:
            used = self.cache.usage().size_bytes
            needed = sum(pin.size_bytes for pin in missing)
            if used + needed > budget:
                raise PolicyRefused(
                    f"The batch needs {needed} bytes for {len(missing)} raw entries, which "
                    f"would take the cache from {used} to {used + needed} bytes, over its "
                    f"{budget}-byte budget; nothing was fetched. Cache.invalidate frees space.",
                    policy=self.policy,
                    locations=locations,
                )

    def prepare(self, pins: Sequence[RawPin]) -> dict[str, tuple[Path, str]]:
        """Verify every pin into the cache; return each one's entry and report transport.

        Cached entries are verified first, then the limits are checked, then the misses are
        fetched in order. The first failure raises, and nothing else is tried.
        """
        present = [pin for pin in pins if self._present(pin)]
        cached = {pin.sha256 for pin in present}
        missing = [pin for pin in pins if pin.sha256 not in cached]
        if self.policy in CANONICAL_READS and self.transport is not None:
            self._check_limits(missing)
        sources: dict[str, tuple[Path, str]] = {}
        for pin in (*present, *missing):
            entry = self.fetch(pin.sha256, pin.size_bytes)
            if entry.from_cache:
                sources[pin.sha256] = (entry.path, CACHE_LABEL)
            else:
                assert self.transport is not None
                sources[pin.sha256] = (entry.path, self.transport.label)
        return sources


class _Resolver:
    """The lakehouse ``RawResolver``'s shape, over the access cache and the call's transport.

    ``resolve_raw_contracts`` checks the whole batch before its first ``resolve``. That first
    call verifies every object the batch still needs into the cache (:meth:`_Session.prepare`)
    before anything is copied into the workspace; each call then returns the verified entry,
    labelled with the transport that brought it the first time and ``cache`` after that, as the
    lab's resolver would.
    """

    def __init__(
        self, session: _Session, contracts: tuple[RawContract, ...], workspace: Path
    ) -> None:
        self.cache_root = session.cache.root(EntryKind.RAW)
        self._session = session
        self._contracts = contracts
        self._workspace = workspace
        self._sources: dict[str, tuple[Path, str]] = {}
        self._served: set[str] = set()
        self.started = False
        """Whether the batch passed its checks and resolution began."""

    def _pending(self) -> list[RawPin]:
        """The pins ``resolve_raw_contracts`` will resolve, each once, in its order.

        It resolves one file per destination (compared without case) that is not already in
        the workspace: the existing ones passed its checks and are reused.
        """
        root = self._workspace.expanduser().resolve()
        destinations: set[str] = set()
        pins: dict[str, RawPin] = {}
        for contract in self._contracts:
            for item in contract.files:
                key = item.destination.as_posix().casefold()
                if key in destinations:
                    continue
                destinations.add(key)
                if not (root / item.destination).exists():
                    pins.setdefault(item.pin.sha256, item.pin)
        return list(pins.values())

    def resolve(self, pin: RawPin) -> ResolvedRaw:
        if not self.started:
            self.started = True
            self._sources = self._session.prepare(self._pending())
        found = self._sources.get(pin.sha256)
        if found is None:
            raise ResolutionError(
                "The workspace changed while the raw contracts were materialised; run it again.",
                policy=self._session.policy,
                locations=(self._session.cache.location(EntryKind.RAW),),
            )
        path, label = found
        if pin.sha256 in self._served:
            label = CACHE_LABEL
        self._served.add(pin.sha256)
        return ResolvedRaw(pin, path, label)


def _path(value: object, what: str) -> Path:
    if isinstance(value, Path):
        return value
    if isinstance(value, str | os.PathLike):
        return Path(value)
    raise TypeError(f"{what} is a path.")


class RawFiles:
    """Raw registry files from the verified cache, or from the one transport selected.

    ``transport`` is selected explicitly; there is none by default, and then only the cache is
    read. ``policy`` is the default for every call (``canonical`` unless given); a call may
    name another.
    """

    def __init__(
        self,
        cache: Cache,
        *,
        transport: RawTransportFactory | None = None,
        policy: Policy | str = Policy.CANONICAL,
    ) -> None:
        if not isinstance(cache, Cache):
            raise TypeError("RawFiles reads through a Cache.")
        if transport is not None and not isinstance(transport, RawTransportFactory):
            raise TypeError("A raw transport is selected with a RawTransportFactory.")
        self._cache = cache
        self._transport = transport
        self._policy = require_supported(policy)

    @property
    def cache(self) -> Cache:
        """The cache read first, whose raw area holds every object fetched."""
        return self._cache

    @property
    def transport(self) -> RawTransportFactory | None:
        """The selected transport, or ``None``: then a miss is never fetched."""
        return self._transport

    @property
    def policy(self) -> Policy:
        """The policy of a call that names none."""
        return self._policy

    def _selected(self, policy: Policy | str | None) -> Policy:
        return require_supported(self._policy if policy is None else policy)

    def _metadata(
        self,
        policy: Policy,
        sha256: str,
        size_bytes: int,
        label: str,
        dataset_id: str | None = None,
    ) -> RetrievalMetadata:
        transport: Transport = "cache"
        provider = WORKSPACE_PROVIDER if label == WORKSPACE_LABEL else CACHE_PROVIDER
        least_privilege: bool | None = None
        if label not in (WORKSPACE_LABEL, CACHE_LABEL):
            selected = self._transport
            assert selected is not None and label == selected.label
            transport = selected.name
            provider = selected.provider_id
            least_privilege = selected.least_privilege
        return RetrievalMetadata(
            dataset_id=dataset_id,
            catalog_sha256=None,
            artifact_sha256=sha256,
            size_bytes=size_bytes,
            policy=policy,
            provider_id=provider,
            role="canonical",
            transport=transport,
            from_cache=transport == "cache",
            verified=True,
            least_privilege=least_privilege,
        )

    def resolve(
        self, sha256: str, size_bytes: int, *, policy: Policy | str | None = None
    ) -> Retrieved[Path]:
        """Return the verified cache entry of one raw object, fetched on a miss if allowed.

        The pin is the object's full SHA-256 and exact size. The cache is read first; on a
        miss under ``canonical`` the selected transport is built and read once (the mirror; the
        registry needs a contract's URL and refuses). The path is the cache entry itself:
        read it, never modify it.
        """
        selected = self._selected(policy)
        entry = _Session(self._cache, self._transport, selected, None).fetch(sha256, size_bytes)
        label = CACHE_LABEL
        if not entry.from_cache:
            assert self._transport is not None  # only a transport fetches
            label = self._transport.label
        return Retrieved(entry.path, self._metadata(selected, sha256, entry.size_bytes, label))

    def _read(self, index: int, path: Path, policy: Policy) -> RawContract:
        try:
            return read_raw_contract(path)
        except (ValueError, OSError) as error:
            # RawDataError, and the JSONDecodeError and UnicodeDecodeError that escape it, are
            # ValueErrors.
            raise ResolutionError(
                f"Raw contract {index} ({shown(path.name)}) was refused "
                f"({type(error).__name__}): it could not be read, or it is not a canonical v1 "
                "registry file-list contract. Nothing was fetched.",
                policy=policy,
                cause=error,
            ) from error

    def _registry_files(
        self, index: int, path: Path, contract: RawContract, policy: Policy
    ) -> list[RegistryFile]:
        """Check every file's URL again, strictly, from the contract's own bytes."""
        name = f"Raw contract {index} ({shown(path.name)})"
        try:
            with path.open("rb") as stream:
                payload = stream.read(_CONTRACT_BYTES + 1)
        except OSError as error:
            raise ResolutionError(
                f"{name} could not be read again to check its URLs ({type(error).__name__}).",
                policy=policy,
                cause=error,
            ) from error
        if hashlib.sha256(payload).hexdigest() != contract.contract_sha256:
            raise ResolutionError(
                f"{name} changed while it was read; it is refused. Nothing was fetched.",
                policy=policy,
            )
        # The same bytes were parsed and validated by read_raw_contract, file by file.
        entries = cast(list[dict[str, object]], json.loads(payload)["files"])
        files: list[RegistryFile] = []
        for number, (entry, item) in enumerate(zip(entries, contract.files, strict=True), 1):
            try:
                location = RegistryLocation.from_url(cast(str, entry["url"]))
            except RegistryRefused as error:
                raise ResolutionError(
                    f"{name}, file {number}: its URL is not exactly of the form "
                    f"{BASE_URL}<commit>/datasets/<id>/... with nothing to normalise, the only "
                    "form the registry is read from. The contract is refused, never normalised; "
                    "nothing was fetched.",
                    policy=policy,
                    cause=error,
                ) from error
            if location.commit != contract.commit or location.path != item.source_path.as_posix():
                raise ResolutionError(
                    f"{name}, file {number}: its URL names another commit or registry path "
                    "than the contract records for it. The contract is refused; nothing was "
                    "fetched.",
                    policy=policy,
                )
            files.append(RegistryFile(location, item.pin.sha256, item.pin.size_bytes))
        return files

    def _report_metadata(
        self, report: dict[str, object], policy: Policy
    ) -> tuple[RetrievalMetadata, ...]:
        """One record per destination (compared without case), in the report's order."""
        records: list[RetrievalMetadata] = []
        destinations: set[str] = set()
        for contract in cast(list[dict[str, object]], report["contracts"]):
            for item in cast(list[dict[str, object]], contract["files"]):
                key = cast(str, item["path"]).casefold()
                if key in destinations:
                    continue
                destinations.add(key)
                records.append(
                    self._metadata(
                        policy,
                        cast(str, item["sha256"]),
                        cast(int, item["size_bytes"]),
                        cast(str, item["transport"]),
                        cast(str, contract["dataset"]),
                    )
                )
        return tuple(records)

    def materialise(
        self,
        contracts: Sequence[Path],
        workspace: Path,
        *,
        policy: Policy | str | None = None,
        layout: ProjectLayout | None = None,
    ) -> Retrieved[dict[str, object]]:
        """Materialise the files of raw contracts at their destinations in ``workspace``.

        ``workspace`` must exist. A file's destination is its contract's ``target`` joined with
        its local path, or, with a ``layout``, its place in that project's layout
        (:class:`ProjectLayout`); the contracts, pins and registry paths are the same either way.
        The value is ``resolve_raw_contracts``' report: each file's transport (``workspace``,
        ``cache``, ``registry`` or ``r2``) and the counts ``unique_destinations``,
        ``workspace_reused``, ``r2_downloads`` and ``cache_hits``. The metadata has one record
        per destination, compared without case, in the order the report first names it. A file
        reused from the workspace is recorded as transport ``cache`` with provider
        ``workspace``: verified local bytes, no fetch.
        """
        selected = self._selected(policy)
        if isinstance(contracts, str | bytes | os.PathLike):
            raise TypeError("contracts is a sequence of contract paths.")
        if layout is not None and not isinstance(layout, ProjectLayout):
            raise TypeError("A layout is a ProjectLayout, or None for each contract's target.")
        paths = tuple(_path(item, "A contract") for item in contracts)
        root = _path(workspace, "The workspace")
        if not paths:
            raise ResolutionError("Select at least one raw contract.", policy=selected)
        parsed: list[RawContract] = []
        files: list[RegistryFile] = []
        for index, path in enumerate(paths, 1):
            contract = self._read(index, path, selected)
            files.extend(self._registry_files(index, path, contract, selected))
            parsed.append(contract)
        # Rebased after every contract passed its checks, before anything is requested or written.
        placed = tuple(parsed) if layout is None else _rebase(layout, paths, parsed, selected)
        session = _Session(self._cache, self._transport, selected, tuple(files))
        resolver = _Resolver(session, placed, root)
        try:
            # The adapter has the shape of the lakehouse's resolver, which is all that is used.
            report = resolve_raw_contracts(cast(RawResolver, resolver), placed, root)
        except AccessError:
            raise
        except (ValueError, OSError) as error:
            # The lakehouse's RawDataError is a ValueError.
            if resolver.started:
                message = (
                    f"Publishing the verified raw files into the workspace failed "
                    f"({type(error).__name__}); no other location is tried."
                )
            else:
                message = (
                    f"The batch of raw contracts was refused before any request "
                    f"({type(error).__name__}): the workspace does not exist, destinations "
                    "conflict, overlap each other or the cache, or leave the workspace, or an "
                    "existing file there is not a regular file with its pinned bytes. Nothing "
                    "was fetched or published."
                )
            raise ResolutionError(
                message,
                policy=selected,
                locations=(f"workspace {root}", self._cache.location(EntryKind.RAW)),
                cause=error,
            ) from error
        return Retrieved(report, self._report_metadata(report, selected))
