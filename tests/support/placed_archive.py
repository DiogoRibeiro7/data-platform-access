"""Placement catalogues over an example base, and example providers as local directories.

:func:`publish_placements` writes a placement catalogue (catalogue schema version 4), encoded by
access's own :func:`~data_platform_access.placements.encode`, into the archive directory of a
base that :func:`support.curated_archive.build_archive` published. :func:`provider_copy` makes a
provider's storage: a local directory holding byte-identical copies of the base's Parquet
artifacts, which the object-storage reader reads through a ``local:<directory>`` target
(:func:`target_settings`). :func:`example_provider` builds an example provider for connectors'
provider registry, and :func:`isolated_providers` gives one test an empty registry of its own.
:func:`record_locations` records every target built and every artifact opened.

A7b: :func:`table_content` is a base table's canonical content hash, computed by access's own
:func:`~data_platform_access.content.content_sha256_of_parquet` from the archived Parquet;
:func:`placed` records it with ``content=True``, and :func:`rows_location` is a serving copy in
an example engine (``example-sql``, format ``table``) whose receipt verified that hash.

Provider IDs, quotas, measurements and receipts are examples: nothing names a real provider,
bucket, host, account or credential.
"""

from __future__ import annotations

import hashlib
import shutil
from collections.abc import Iterable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO

import pytest
from data_platform_connectors.providers import registry
from data_platform_core.config.providers import (
    Basis,
    Capability,
    Evidence,
    Measurement,
    Provider,
    ProviderStatus,
    Quota,
)

from data_platform_access.content import content_sha256_of_parquet
from data_platform_access.placements import (
    BaseCatalogue,
    Location,
    Namespace,
    Receipt,
    TablePlacement,
    Verified,
    encode,
    identity_of,
    key,
)
from data_platform_access.result import Role
from data_platform_access.targets import (
    TARGETS_VARIABLE,
    ObjectStoreReader,
    Targets,
    target_variable,
)
from support.curated_archive import DATASETS, Published

P1 = "example-a"
P2 = "example-b"
P3 = "example-c"
"""Example provider IDs."""
ENGINE = "s3"
FORMAT = "parquet"
NAMESPACE: Namespace = "catalog/v2"
"""The namespace of every example base: generic Silver catalogues."""
ROWS_ENGINE = "example-sql"
ROWS_FORMAT = "table"
"""The example engine and format of a serving copy read as rows."""
METRIC = "class-b-operations"
UNIT = "operations"
LIMIT = 1000.0
"""The example quota every example provider has: 1000 operations a month."""


def reference(provider_id: str, sha256: str) -> str:
    """An example receipt reference: the SHA-256 of an example receipt record."""
    record = f"example verification of {sha256} at {provider_id}"
    return hashlib.sha256(record.encode()).hexdigest()


def location(
    provider_id: str,
    sha256: str,
    *,
    role: Role = "canonical",
    verified: Verified = "parquet_sha256",
    engine: str = ENGINE,
    format: str = FORMAT,
) -> Location:
    """A location of ``provider_id`` whose receipt verified ``sha256``."""
    receipt = Receipt(verified, sha256, reference(provider_id, sha256))
    return Location(provider_id, engine, format, role, receipt)


def rows_location(
    provider_id: str, content_sha256: str, *, engine: str = ROWS_ENGINE, format: str = ROWS_FORMAT
) -> Location:
    """A serving copy at ``provider_id`` in another engine, whose receipt verified the content."""
    return location(
        provider_id,
        content_sha256,
        role="serving",
        verified="content_sha256",
        engine=engine,
        format=format,
    )


def table_content(base: Published, dataset: str) -> str:
    """The canonical content hash of ``dataset`` in ``base``, from its archived Parquet."""
    return content_sha256_of_parquet(base.archive / artifact_key(base.parquet(dataset)))


def placed(
    base: Published, *located: tuple[str, Role], content: bool = False
) -> list[TablePlacement]:
    """Every table of ``base`` at each ``(provider, role)``, with receipts for its own bytes.

    With ``content``, each table records its canonical content hash as well.
    """
    return [
        TablePlacement(
            dataset,
            base.parquet(dataset),
            tuple(
                location(provider, base.parquet(dataset), role=role) for provider, role in located
            ),
            table_content(base, dataset) if content else None,
        )
        for dataset in DATASETS
    ]


def publish_placements(base: Published, tables: Iterable[TablePlacement]) -> str:
    """Write the placement catalogue of ``tables`` over ``base`` into its archive; its identity."""
    payload = encode(BaseCatalogue(NAMESPACE, base.catalog_sha256), tables)
    identity = identity_of(payload)
    path = base.archive / key(identity)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return identity


def artifact_key(sha256: str) -> str:
    return f"parquet/v1/{sha256}.parquet"


def provider_copy(base: Published, root: Path, datasets: Iterable[str] = DATASETS) -> Path:
    """A provider's storage: ``root`` holding byte-identical copies of the base's tables."""
    root.mkdir(parents=True, exist_ok=True)
    for dataset in datasets:
        name = artifact_key(base.parquet(dataset))
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(base.archive / name, target)
    return root


def target_settings(directories: Mapping[str, Path]) -> dict[str, str]:
    """The local settings that make each provider's target a local directory."""
    return {
        TARGETS_VARIABLE: ",".join(directories),
        **{target_variable(provider): f"local:{path}" for provider, path in directories.items()},
    }


def example_provider(
    provider_id: str,
    *,
    status: ProviderStatus = ProviderStatus.OPERATIONAL,
    object_storage: Evidence = Evidence.DOCUMENTED,
    quotas: bool = True,
) -> Provider:
    """An example provider offering object storage, with the example quota."""
    quota = Quota(METRIC, LIMIT, UNIT, "month", "account", "example quota")
    return Provider(
        provider_id=provider_id,
        supplier="Example supplier",
        service="Example object storage",
        plan="example",
        env_file=None,
        capabilities={Capability.OBJECT_STORAGE: object_storage},
        quotas=(quota,) if quotas else (),
        spending_guard="example",
        docs="example",
        status=status,
    )


def measurement(
    provider_id: str, used: float | None, *, basis: Basis = Basis.MEASURED
) -> Measurement:
    """An example measurement of the example quota."""
    return Measurement(provider_id, METRIC, used, UNIT, "example measurement", basis=basis)


def isolated_providers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the test an empty provider registry of its own; the process's is restored after."""
    monkeypatch.setattr(registry, "_registered", {})


@dataclass
class Opened:
    """Every target built and every artifact opened, in order."""

    targets: list[str] = field(default_factory=list)
    """The provider ID of every target built."""
    artifacts: list[tuple[str, str]] = field(default_factory=list)
    """``(provider ID, Parquet SHA-256)`` of every artifact opened."""


def record_locations(monkeypatch: pytest.MonkeyPatch) -> Opened:
    """Record every target built and artifact opened through the object-storage reader."""
    opened = Opened()
    open_target = Targets.open
    open_artifact = ObjectStoreReader.open_artifact

    def recording_open(
        self: Targets, location: Location, *, require_least_privilege: bool = False
    ) -> object:
        opened.targets.append(location.provider_id)
        return open_target(self, location, require_least_privilege=require_least_privilege)

    def recording_artifact(
        self: ObjectStoreReader, sha256: str
    ) -> AbstractContextManager[tuple[int, BinaryIO]]:
        opened.artifacts.append((self.provider_id, sha256))
        return open_artifact(self, sha256)

    monkeypatch.setattr(Targets, "open", recording_open)
    monkeypatch.setattr(ObjectStoreReader, "open_artifact", recording_artifact)
    return opened
