"""Targets: a location's logical provider ID resolved to something that can read it.

A placement catalogue (:mod:`~data_platform_access.placements`) names where a table is only by
logical names: a provider ID, an engine and a format. What that provider is on this machine - a
local directory, an S3-compatible bucket read with one of data-platform-connectors' storage
roles - comes from local settings only, the environment, and never from the catalogue:

* ``DATA_PLATFORM_TARGETS`` lists the providers this machine has targets for, as provider IDs
  separated by commas (``example-a,example-b``). A provider it does not list has no target.
* ``DATA_PLATFORM_TARGET_<PROVIDER>`` is each listed provider's target, the provider ID in
  uppercase with hyphens as underscores (``example-a`` is ``DATA_PLATFORM_TARGET_EXAMPLE_A``).
  Its value is ``<kind>:<argument>``; the kind selects how the reader of the location's engine
  and format reaches it. The object-storage reader (engine ``s3``, format ``parquet``) takes:

  - ``local:<directory>``, a directory laid out as the curated archive (``parquet/v1/<sha256>
    .parquet``), which must exist and is never created; for tests and local copies;
  - ``s3:curated-read``, connectors' ``curated-read`` role resolved from the environment as
    the curated archive's is (``DPL_CURATED_BUCKET``, ``DPL_CURATED_ENDPOINT`` or
    ``R2_ACCOUNT_ID``, the read-only pair, failing that the publisher pair, which is not least
    privilege; never the legacy settings);
  - ``s3:curated-read:<PREFIX>``, the same role resolved from the variables that start with
    ``PREFIX`` (an uppercase name ending in ``_``), with the prefix removed: ``EXAMPLE_B_`` reads
    ``EXAMPLE_B_DPL_CURATED_BUCKET`` as ``DPL_CURATED_BUCKET``, so two buckets can be targets of
    two providers.

A target setting may name a role, a settings prefix or a path, and nothing else: credentials
stay in the role's own variables. No setting is read, and nothing is constructed, until a
location is actually read (:meth:`Targets.open`); a read from the cache never gets here. A
setting's value is never shown: errors name the variables to fix, and :attr:`Location.label
<data_platform_access.placements.Location.label>` names a location by its logical names only.

Readers are an extension point keyed by engine and format (:data:`READERS`,
:func:`register_reader`). This module registers the object-storage reader of Parquet artifacts;
the relational, document and analytical readers (A8-A10) register theirs, with the capability
each needs from its provider. Those read a serving copy as rows, not bytes: their factory
returns a :class:`~data_platform_access.serving.RowReader`, which the client runs through
:func:`~data_platform_access.serving.read_serving` for a location whose receipt verified the
table's content hash (limits checked before :meth:`Targets.open`, rows verified before anything
is returned), so a reader of rows only registers itself.
"""

from __future__ import annotations

import os
import re
import threading
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO, Protocol, runtime_checkable

from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.roles import StorageRole, resolve_object_store
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.extensions import ExtensionPoint, RegistryError
from data_platform_core.config.providers import Capability
from data_platform_core.storage.store import BlobStore

from data_platform_access.errors import AccessError
from data_platform_access.placements import Location, PlacementError, logical_name

TARGETS_VARIABLE = "DATA_PLATFORM_TARGETS"
"""The providers this machine has targets for: provider IDs separated by commas."""
TARGET_VARIABLE_PREFIX = "DATA_PLATFORM_TARGET_"
"""The prefix of each provider's target setting."""
OBJECT_STORAGE_ENGINE = "s3"
"""The engine of S3-compatible object storage, whose reader this module registers."""
PARQUET_FORMAT = "parquet"
"""The format of a Parquet artifact."""
ARTIFACT_PREFIX = "parquet/v1"
"""The key prefix of Parquet artifacts in an object-storage target, as in the curated archive."""
TARGET_ROLES = frozenset({StorageRole.CURATED_READ})
"""The storage roles an S3 target may name: read-only roles that hold Parquet artifacts."""

_KIND = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_PREFIX = re.compile(r"[A-Z][A-Z0-9_]*_")
_SHA256 = re.compile(r"[0-9a-f]{64}")


class TargetError(ValueError):
    """A target cannot be resolved or built. The message names settings, never their values."""

    def __init__(self, message: str, *, settings: tuple[str, ...] = ()) -> None:
        super().__init__(message)
        self.settings = settings
        """The names of the settings to fix."""


class TargetRefused(TargetError):
    """The target would be read with a credential broader than least privilege, which is
    required."""


def target_variable(provider_id: str) -> str:
    """Return the name of the setting that holds ``provider_id``'s target."""
    name = logical_name(provider_id, "A provider ID")
    return TARGET_VARIABLE_PREFIX + name.upper().replace("-", "_")


@dataclass(frozen=True, slots=True)
class TargetSetting:
    """One provider's target setting, parsed but not yet used. Its argument is never shown."""

    provider_id: str
    variable: str
    """The setting it was read from."""
    kind: str
    """How the target is reached (``local`` or ``s3`` for the object-storage reader)."""
    argument: str = field(repr=False)
    """A path, or a role and a settings prefix; never shown."""


@runtime_checkable
class ArtifactReader(Protocol):
    """What the object-storage reader gives: one Parquet artifact opened by its SHA-256."""

    @property
    def provider_id(self) -> str: ...

    @property
    def least_privilege(self) -> bool | None:
        """Whether a read-only credential is used, or ``None`` when no credential is."""
        ...

    def open_artifact(self, sha256: str) -> AbstractContextManager[tuple[int, BinaryIO]]:
        """Open ``parquet/v1/<sha256>.parquet``: its declared length and a stream."""
        ...


ReaderFactory = Callable[[TargetSetting, Mapping[str, str], bool], object]
"""Builds a reader from a provider's target setting, the environment the setting was read from,
and whether least privilege is required. The object-storage reader is an
:class:`ArtifactReader`; the readers of later pull requests define their own interfaces."""


@dataclass(frozen=True, slots=True)
class ReaderSpec:
    """A reader of the locations of one engine and format, and the capability it needs."""

    engine: str
    format: str
    capability: Capability
    """What the location's provider must offer (checked against connectors' provider registry
    by the router)."""
    factory: ReaderFactory

    def __post_init__(self) -> None:
        logical_name(self.engine, "A reader's engine")
        logical_name(self.format, "A reader's format")
        if not isinstance(self.capability, Capability):
            raise TypeError("A reader names the Capability its provider must offer.")
        if not callable(self.factory):
            raise TypeError("A reader's factory is callable.")


READERS = ExtensionPoint("location readers of data-platform-access")
"""Loaded before every lookup of a reader, so that a composition root can add the readers of
other engines (A8-A10) without this module importing them."""

_lock = threading.Lock()
_readers: dict[tuple[str, str], ReaderSpec] = {}


def register_reader(spec: ReaderSpec) -> None:
    """Register the reader of ``spec.engine`` and ``spec.format``.

    Registering an equal reader again is a no-op; another reader for a registered engine and
    format raises :class:`~data_platform_core.config.extensions.RegistryError`.
    """
    if not isinstance(spec, ReaderSpec):
        raise TypeError("Register a ReaderSpec.")
    with _lock:
        known = _readers.setdefault((spec.engine, spec.format), spec)
    if known != spec:
        raise RegistryError(f"Another reader is registered for {spec.engine}/{spec.format}.")


def reader_for(engine: str, format: str) -> ReaderSpec | None:
    """Return the reader registered for ``engine`` and ``format``, or ``None``."""
    READERS.load()
    with _lock:
        return _readers.get((engine, format))


def _directory(setting: TargetSetting) -> Path:
    directory = Path(setting.argument).expanduser()
    if not directory.is_absolute() or not directory.is_dir():
        raise TargetError(
            f"The local target of provider {setting.provider_id} is not an existing directory "
            "given by an absolute path, and a read never creates one.",
            settings=(setting.variable,),
        )
    return directory


def _role(setting: TargetSetting) -> tuple[StorageRole, str]:
    """The S3 target's storage role and settings prefix (empty for the environment's names)."""
    role_name, _, prefix = setting.argument.partition(":")
    roles = {role.value: role for role in TARGET_ROLES}
    if role_name not in roles or (prefix and _PREFIX.fullmatch(prefix) is None):
        names = ", ".join(sorted(roles))
        raise TargetError(
            f"The S3 target of provider {setting.provider_id} is s3:<role> or "
            f"s3:<role>:<PREFIX>, with the role one of {names} and the prefix an uppercase "
            "name ending in an underscore.",
            settings=(setting.variable,),
        )
    return roles[role_name], prefix


def _view(environ: Mapping[str, str], prefix: str) -> dict[str, str]:
    """The settings that start with ``prefix``, with the prefix removed."""
    if not prefix:
        return dict(environ)
    start = len(prefix)
    return {name[start:]: value for name, value in environ.items() if name.startswith(prefix)}


@contextmanager
def open_object(store: BlobStore, key: str) -> Iterator[tuple[int, BinaryIO]]:
    """Open one object of a target's store: its declared length and a stream read bounded.

    An S3 store makes one GET (``S3BlobStore.open_reader``, which issues no HEAD or listing);
    a local store opens the regular file below its root. A missing object raises
    :class:`FileNotFoundError`. The S3 adapter reports any error raised while its stream is
    open as its own ``StorageError``; one that the cache raised (an :class:`~data_platform_
    access.errors.AccessError`, such as a failed verification) is raised as it was.
    """
    try:
        if isinstance(store, S3BlobStore):
            with store.open_reader(key) as (length, stream):
                yield length, stream
            return
        if isinstance(store, LocalBlobStore):
            path = store.root / key
            if not path.resolve().is_relative_to(store.root):
                raise ValueError("The key resolves outside the target's directory.")
            if path.is_symlink() or not path.is_file():
                raise FileNotFoundError("The target holds no regular file under this key.")
            with path.open("rb") as stream:
                yield os.fstat(stream.fileno()).st_size, stream
            return
        raise TypeError(f"Unsupported target store {type(store).__name__}.")
    except Exception as error:
        context = error.__context__
        if isinstance(context, AccessError) and not isinstance(error, AccessError):
            raise context from None
        raise


@dataclass(frozen=True, slots=True)
class ObjectStoreReader:
    """Parquet artifacts in an object store: a local directory or an S3-compatible bucket."""

    provider_id: str
    store: BlobStore = field(repr=False)
    least_privilege: bool | None
    """``None`` for a local directory; for S3, whether the role's read-only pair is used."""

    def open_artifact(self, sha256: str) -> AbstractContextManager[tuple[int, BinaryIO]]:
        """Open ``parquet/v1/<sha256>.parquet``."""
        if not isinstance(sha256, str) or _SHA256.fullmatch(sha256) is None:
            raise ValueError("An artifact is opened by its full lowercase SHA-256.")
        return open_object(self.store, f"{ARTIFACT_PREFIX}/{sha256}.parquet")


def object_store_reader(
    setting: TargetSetting, environ: Mapping[str, str], require_least_privilege: bool
) -> ObjectStoreReader:
    """Build the object-storage reader of one provider's target setting.

    ``local:<directory>`` gives a ``LocalBlobStore`` of an existing directory. ``s3:<role>``
    and ``s3:<role>:<PREFIX>`` resolve connectors' role with ``resolve_object_store`` from the
    environment (or its prefixed view), without legacy credentials or locations and without
    settings files, then build its ``S3BlobStore``; with ``require_least_privilege``, a
    credential broader than the role's read-only pair raises :class:`TargetRefused` before the
    store is built. Nothing is requested here.
    """
    if setting.kind == "local":
        return ObjectStoreReader(setting.provider_id, LocalBlobStore(_directory(setting)), None)
    if setting.kind != "s3":
        raise TargetError(
            f"Provider {setting.provider_id}'s target is of a kind the object-storage reader "
            "does not know; it takes local:<directory>, s3:<role> or s3:<role>:<PREFIX>.",
            settings=(setting.variable,),
        )
    role, prefix = _role(setting)
    try:
        settings = resolve_object_store(
            role,
            environ=_view(environ, prefix),
            root=None,
            allow_legacy_credentials=False,
            allow_legacy_locations=False,
        )
    except ConfigurationError as error:
        names = tuple(prefix + name for name in (*error.missing, *error.invalid))
        raise TargetError(
            f"The {role.value} role of provider {setting.provider_id}'s target is not usable "
            f"({', '.join(names) or 'its settings are incomplete'}).",
            settings=(setting.variable, *names),
        ) from error
    if require_least_privilege and not settings.least_privilege:
        broader = prefix + settings.credential_names[0]
        raise TargetRefused(
            f"Provider {setting.provider_id}'s target would be read with {broader} and its "
            f"pair, broader than the {role.value} role's read-only pair, and least privilege "
            "is required.",
            settings=(broader,),
        )
    try:
        store = settings.open()
    except Exception as error:
        raise TargetError(
            f"The client of provider {setting.provider_id}'s target could not be built "
            f"({type(error).__name__}).",
            settings=(setting.variable,),
        ) from error
    return ObjectStoreReader(setting.provider_id, store, settings.least_privilege)


register_reader(
    ReaderSpec(
        OBJECT_STORAGE_ENGINE, PARQUET_FORMAT, Capability.OBJECT_STORAGE, object_store_reader
    )
)


class Targets:
    """Provider IDs resolved to readers, from local settings only, when a location is read.

    ``environ`` is the environment the settings are read from (the process's when ``None``,
    read when a location is opened). Making a ``Targets`` reads and builds nothing.
    """

    def __init__(self, environ: Mapping[str, str] | None = None) -> None:
        if environ is not None and not isinstance(environ, Mapping):
            raise TypeError("environ is a mapping of setting names to values.")
        self._environ = environ

    def _settings(self) -> Mapping[str, str]:
        return os.environ if self._environ is None else self._environ

    def providers(self) -> tuple[str, ...]:
        """The providers :data:`TARGETS_VARIABLE` lists, in its order; none when it is unset."""
        value = self._settings().get(TARGETS_VARIABLE, "").strip()
        if not value:
            return ()
        names = tuple(name.strip() for name in value.split(","))
        try:
            for name in names:
                logical_name(name, "A provider ID")
        except PlacementError:
            raise TargetError(
                f"{TARGETS_VARIABLE} lists provider IDs (logical names) separated by commas.",
                settings=(TARGETS_VARIABLE,),
            ) from None
        if len(set(names)) != len(names):
            raise TargetError(
                f"{TARGETS_VARIABLE} lists a provider more than once.", settings=(TARGETS_VARIABLE,)
            )
        return names

    def setting(self, provider_id: str) -> TargetSetting:
        """Return ``provider_id``'s target setting, or raise :class:`TargetError`.

        The provider must be listed in :data:`TARGETS_VARIABLE` and its setting must be
        ``<kind>:<argument>`` with a logical kind and a nonempty argument.
        """
        variable = target_variable(provider_id)
        if provider_id not in self.providers():
            raise TargetError(
                f"Provider {provider_id} has no target on this machine: {TARGETS_VARIABLE} does "
                "not list it.",
                settings=(TARGETS_VARIABLE, variable),
            )
        value = self._settings().get(variable, "").strip()
        kind, separator, argument = value.partition(":")
        if not value or not separator or not argument or _KIND.fullmatch(kind) is None:
            raise TargetError(
                f"Provider {provider_id}'s target is <kind>:<argument>, such as "
                "local:<directory> or s3:<role>.",
                settings=(variable,),
            )
        return TargetSetting(provider_id, variable, kind, argument)

    def open(self, location: Location, *, require_least_privilege: bool = False) -> object:
        """Build the reader of ``location`` from its provider's target setting.

        The reader is the one registered for the location's engine and format; its setting is
        read now, and the reader's client built now, and no earlier. Raises
        :class:`TargetError` (with :attr:`TargetError.settings`) when no reader is registered,
        the provider has no target, or its target is not usable, and :class:`TargetRefused`
        for a credential broader than least privilege when that is required.
        """
        if not isinstance(location, Location):
            raise TypeError("A target is opened for a Location.")
        spec = reader_for(location.engine, location.format)
        if spec is None:
            raise TargetError(
                f"No reader is installed for {location.engine}/{location.format} locations; "
                "this version reads Parquet artifacts in object storage (s3/parquet)."
            )
        return spec.factory(
            self.setting(location.provider_id), self._settings(), require_least_privilege
        )
