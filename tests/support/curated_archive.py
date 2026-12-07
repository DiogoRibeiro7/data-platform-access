"""A synthetic curated archive, built by the lakehouse's own code, and recording stand-ins.

:func:`build_archive` writes a generic Silver (catalogue schema version 2) archive into a
directory, as the lakehouse's tests build theirs (``tests/test_generic_curation.py``'s
``_fixture`` and ``tests/test_generic_archive.py``'s ``_batch``): example raw files at an
example registry commit, an example registry catalogue and a two-table recipe, curated by
``curation.generic.curate`` (DuckDB), bound to those inputs by ``archive.generic.from_generic``
and published by ``archive.catalogue.publish_catalogue`` into a ``LocalBlobStore``. Nothing is
real data, and no identity is frozen: the Parquet bytes, and so every SHA-256, are DuckDB's.

:func:`record_archive` patches :mod:`data_platform_access.client` so that every local archive
store it constructs, every archive object it opens and every listing it makes is recorded.
:func:`record_r2` makes the R2 archive an in-memory :class:`CuratedClient` behind the real
``S3BlobStore``, serving a directory built by :func:`build_archive` under the curated prefix.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterator
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.roles import CURATED_PREFIX
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_core.storage.store import BlobStore, StoredObject
from data_platform_lakehouse.archive.catalogue import canonical, publish_catalogue
from data_platform_lakehouse.archive.generic import from_generic
from data_platform_lakehouse.curation.generic import curate, read_plan
from data_platform_lakehouse.raw.inventory import read_inventory
from data_platform_lakehouse.raw.mirror import RawPin, RawResolver

from data_platform_access import client as client_module

COMMIT = "a" * 40
"""The example registry commit the raw files are pinned to (the lakehouse tests' value)."""
OBSERVATIONS = "example.observations"
COUNTS = "example.counts"
DATASETS = (COUNTS, OBSERVATIONS)
"""The two tables of every catalogue, in the catalogue's order."""
VARIANTS: tuple[tuple[bytes, bytes], ...] = (
    (
        b"year,value\n2020,1.5\n2021,\n",
        b"region,year,count\nnorth,2020,3\nsouth,2020,4\nnorth,2021,5\n",
    ),
    (
        b"year,value\n2020,1.5\n2021,2.5\n",
        b"region,year,count\nnorth,2020,3\nsouth,2020,4\nnorth,2021,6\n",
    ),
)
"""The raw files of each catalogue version: observations, then counts."""

READ_SETTINGS = {
    "DPL_CURATED_BUCKET": "example-bucket",
    "DPL_CURATED_ENDPOINT": f"https://{'0' * 32}.r2.cloudflarestorage.com",
    "DPL_CURATED_READ_ACCESS_KEY_ID": "1" * 32,
    "DPL_CURATED_READ_SECRET_ACCESS_KEY": "2" * 64,
}
"""Example values with the shapes the ``curated-read`` role checks, its own read-only pair."""
PUBLISHER_SETTINGS = {
    "DPL_CURATED_BUCKET": "example-bucket",
    "DPL_CURATED_ENDPOINT": f"https://{'0' * 32}.r2.cloudflarestorage.com",
    "DPL_CURATED_ACCESS_KEY_ID": "3" * 32,
    "DPL_CURATED_SECRET_ACCESS_KEY": "4" * 64,
}
"""Example values with only the publisher pair, which ``curated-read`` falls back to."""


@dataclass(frozen=True)
class Published:
    """One catalogue published into an archive directory."""

    archive: Path
    catalog_sha256: str
    tables: dict[str, dict[str, object]]
    """Each table's ``describe()`` record from the publication report, by dataset ID."""

    def parquet(self, dataset: str) -> str:
        return str(self.tables[dataset]["parquet_sha256"])

    def size(self, dataset: str) -> int:
        size = self.tables[dataset]["size_bytes"]
        assert isinstance(size, int)
        return size

    def object_keys(self) -> list[str]:
        """The archive keys of the catalogue and its tables."""
        return [
            f"catalog/v2/{self.catalog_sha256}.json",
            *(f"parquet/v1/{self.parquet(dataset)}.parquet" for dataset in DATASETS),
        ]


def _registry_documents(root: Path, files: list[tuple[str, RawPin]]) -> tuple[Path, Path]:
    manifest = root / "inventory.json"
    manifest.write_bytes(
        canonical(
            {
                "commit": COMMIT,
                "key_format": "sha256/<sha256 of the file bytes>",
                "files": [
                    {
                        "dataset_id": "example",
                        "path": path,
                        "sha256": pin.sha256,
                        "bytes": pin.size_bytes,
                        "key": pin.key,
                    }
                    for path, pin in files
                ],
            }
        )
    )
    catalog = root / "catalog.json"
    catalog.write_bytes(
        canonical(
            {
                "schema_version": 1,
                "datasets": [
                    {
                        "id": "example",
                        "path": "datasets/example",
                        "title": "Example annual observations",
                        "description": "Reviewed example values",
                        "snapshot": "2021",
                        "source": {
                            "publisher": "Example publisher",
                            "url": "https://example.org/source",
                        },
                        "license": {
                            "name": "CC BY 4.0",
                            "url": "https://creativecommons.org/licenses/by/4.0/",
                            "redistribution": "allowed",
                        },
                    }
                ],
            }
        )
    )
    return manifest, catalog


def _recipe(root: Path, observations: str, counts: str) -> Path:
    recipe = root / "recipe.json"
    recipe.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "tables": [
                    {
                        "dataset_id": OBSERVATIONS,
                        "sources": [observations],
                        "format": "csv",
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "expected_rows": 2,
                    },
                    {
                        "dataset_id": COUNTS,
                        "sources": [counts],
                        "format": "csv",
                        "columns": [
                            {"name": "region", "type": "VARCHAR", "nullable": False},
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "count", "type": "BIGINT", "nullable": False},
                        ],
                        "grain": ["region", "year"],
                        "expected_rows": 3,
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    return recipe


def build_archive(work: Path, archive: Path, *, variant: int = 0) -> Published:
    """Curate one variant's example files and publish its catalogue into ``archive``."""
    work.mkdir(parents=True)
    raw_cache = work / "raw-cache"
    files: list[tuple[str, RawPin]] = []
    for name, payload in zip(("observations.csv", "counts.csv"), VARIANTS[variant], strict=True):
        pin = RawPin(hashlib.sha256(payload).hexdigest(), len(payload))
        target = raw_cache / pin.key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        files.append((f"datasets/example/raw/{name}", pin))
    manifest, catalog = _registry_documents(work, files)
    recipe = _recipe(work, files[0][0], files[1][0])
    trusted = read_inventory(manifest, catalog, expected_commit=COMMIT)
    output = work / "silver"
    result = curate(read_plan(recipe, trusted), RawResolver(raw_cache), output)
    prepared, candidates = from_generic(
        root=output,
        manifest_sha256=str(result["manifest_sha256"]),
        recipe=recipe,
        inventory_manifest=manifest,
        registry_catalog=catalog,
        registry_commit=COMMIT,
    )
    report = publish_catalogue(LocalBlobStore(archive), prepared, candidates)
    tables = report["tables"]
    assert isinstance(tables, list)
    return Published(
        archive,
        str(report["catalog_sha256"]),
        {str(table["dataset_id"]): table for table in tables},
    )


@dataclass
class Recorded:
    """Every local archive store the client constructed, and what it read and listed."""

    stores: list[LocalBlobStore] = field(default_factory=list)
    reads: list[str] = field(default_factory=list)
    """The key of every archive object opened, in order."""
    listings: list[str] = field(default_factory=list)
    """The prefix of every archive listing, in order."""


def record_archive(monkeypatch: pytest.MonkeyPatch) -> Recorded:
    """Record every local archive store, read and listing of the client from now on."""
    recorded = Recorded()
    reader = client_module._reader

    class RecordingStore(LocalBlobStore):
        def __init__(self, root: str | Path) -> None:
            super().__init__(root)
            recorded.stores.append(self)

        def list_objects(self, prefix: str = "") -> list[StoredObject]:
            recorded.listings.append(prefix)
            return super().list_objects(prefix)

    def recording_reader(
        store: BlobStore, key: str
    ) -> AbstractContextManager[tuple[int, BinaryIO]]:
        recorded.reads.append(key)
        return reader(store, key)

    monkeypatch.setattr(client_module, "LocalBlobStore", RecordingStore)
    monkeypatch.setattr(client_module, "_reader", recording_reader)
    return recorded


class ServiceError(Exception):
    """What an S3 client raises for a failed request; its text carries what must not leak."""

    def __init__(self, code: str, text: str) -> None:
        super().__init__(text)
        self.response = {"Error": {"Code": code, "Message": text}}


class Body:
    """A GET's streaming body: records the size of every read, and whether it was closed."""

    def __init__(self, payload: bytes) -> None:
        self._stream = io.BytesIO(payload)
        self.requested: list[int] = []
        self.returned = 0
        self.closed = False

    def read(self, size: int = -1) -> bytes:
        self.requested.append(size)
        chunk = self._stream.read(size)
        self.returned += len(chunk)
        return chunk

    def close(self) -> None:
        self.closed = True


@dataclass
class R2Built:
    """The S3 adapters built for the R2 archive, and what their client was asked."""

    adapters: list[dict[str, object]] = field(default_factory=list)
    """The keyword arguments of each ``S3BlobStore.from_boto3`` call."""
    gets: list[str] = field(default_factory=list)
    """The key of every GET, with the curated prefix."""
    lists: list[str] = field(default_factory=list)
    """The prefix of every listing request."""
    bodies: list[Body] = field(default_factory=list)
    errors: dict[str, ServiceError] = field(default_factory=dict)
    """A GET of one of these keys (without the prefix) raises the error."""
    lengths: dict[str, int] = field(default_factory=dict)
    """A length announced instead of the object's, by key (without the prefix)."""
    served: dict[str, bytes] = field(default_factory=dict)
    """Bytes served instead of the object's, by key (without the prefix)."""


class CuratedClient:
    """An in-memory S3 client for the curated archive: GETs and listings, each recorded.

    It serves the files of an archive directory under the role's key prefix, as R2 would.
    """

    def __init__(self, built: R2Built, archive: Path) -> None:
        self.built = built
        self.archive = archive

    def _objects(self) -> Iterator[tuple[str, Path]]:
        for path in sorted(self.archive.rglob("*")):
            if path.is_file():
                yield f"{CURATED_PREFIX}/{path.relative_to(self.archive).as_posix()}", path

    def get_object(self, **kwargs: object) -> dict[str, object]:
        key = str(kwargs["Key"])
        self.built.gets.append(key)
        logical = key.removeprefix(f"{CURATED_PREFIX}/")
        if logical in self.built.errors:
            raise self.built.errors[logical]
        path = self.archive / logical
        if not key.startswith(f"{CURATED_PREFIX}/") or not path.is_file():
            raise ServiceError("NoSuchKey", "missing")
        payload = self.built.served.get(logical, path.read_bytes())
        body = Body(payload)
        self.built.bodies.append(body)
        return {"ContentLength": self.built.lengths.get(logical, len(payload)), "Body": body}

    def list_objects_v2(self, **kwargs: object) -> dict[str, object]:
        prefix = str(kwargs["Prefix"])
        self.built.lists.append(prefix)
        contents = [
            {"Key": key, "Size": path.stat().st_size}
            for key, path in self._objects()
            if key.startswith(prefix)
        ]
        return {"Contents": contents, "IsTruncated": False}

    def put_object(self, **kwargs: object) -> dict[str, object]:
        raise AssertionError("the curated archive is read only")

    def head_object(self, **kwargs: object) -> dict[str, object]:
        raise AssertionError("the curated archive is read with GET and listings only")


def record_r2(monkeypatch: pytest.MonkeyPatch, archive: Path) -> R2Built:
    """Serve ``archive`` as the R2 curated archive, and record every adapter and request."""
    built = R2Built()

    def from_boto3(**kwargs: Any) -> S3BlobStore:
        built.adapters.append(kwargs)
        return S3BlobStore(
            CuratedClient(built, archive), str(kwargs["bucket"]), str(kwargs["key_prefix"])
        )

    monkeypatch.setattr(S3BlobStore, "from_boto3", from_boto3)
    return built
