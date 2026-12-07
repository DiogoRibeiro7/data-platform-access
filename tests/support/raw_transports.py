"""Recording stand-ins for the transports the raw facade builds; no network is used.

:func:`record_builds` patches :mod:`data_platform_access.raw` so that every
:class:`~data_platform_access.transports.registry.RegistryTransport` it builds is recorded, and
the S3 adapter the lakehouse's ``open_registry_mirror`` builds for the raw mirror is an
in-memory :class:`MirrorClient` behind the real ``S3BlobStore``. The registry itself is played
by the opener a test gives the registry transport.
"""

from __future__ import annotations

import io
from dataclasses import dataclass, field
from typing import Any

import pytest
from data_platform_connectors.object_storage.s3 import S3BlobStore

from data_platform_access import raw as raw_module
from data_platform_access.transports.registry import RegistryTransport

MIRROR_SETTINGS = {
    "DPL_MIRROR_BUCKET": "example-mirror",
    "DPL_MIRROR_ENDPOINT": f"https://{'0' * 32}.r2.cloudflarestorage.com",
    "DPL_MIRROR_ACCESS_KEY_ID": "1" * 32,
    "DPL_MIRROR_SECRET_ACCESS_KEY": "2" * 64,
}
"""Example values with the shapes the ``raw-mirror-read`` role checks; none is real."""


@dataclass
class Built:
    """Every transport built, and what the mirror serves and was asked for."""

    registry: list[RegistryTransport] = field(default_factory=list)
    """The registry transports built, in order."""
    mirror: list[dict[str, object]] = field(default_factory=list)
    """The keyword arguments of each S3 adapter built for the mirror."""
    mirror_keys: list[str] = field(default_factory=list)
    """The key of every GET the mirror answered or refused."""
    mirror_objects: dict[str, bytes] = field(default_factory=dict)
    """What the mirror serves, by SHA-256; a digest that is not here is a missing object."""
    mirror_lengths: dict[str, int] = field(default_factory=dict)
    """A length the mirror announces instead of the served object's, by SHA-256."""


class MissingObject(Exception):
    """The error an S3 client raises for a missing key."""

    def __init__(self) -> None:
        super().__init__("missing")
        self.response = {"Error": {"Code": "NoSuchKey"}}


class MirrorClient:
    """An in-memory S3 client for the raw mirror: GETs only, each one recorded."""

    def __init__(self, built: Built) -> None:
        self.built = built

    def get_object(self, **kwargs: object) -> dict[str, object]:
        key = str(kwargs["Key"])
        self.built.mirror_keys.append(key)
        sha256 = key.removeprefix("sha256/")
        if sha256 not in self.built.mirror_objects:
            raise MissingObject
        payload = self.built.mirror_objects[sha256]
        length = self.built.mirror_lengths.get(sha256, len(payload))
        return {"ContentLength": length, "Body": io.BytesIO(payload)}

    def put_object(self, **kwargs: object) -> dict[str, object]:
        raise AssertionError("the mirror is read only")

    def head_object(self, **kwargs: object) -> dict[str, object]:
        raise AssertionError("the mirror is read with GET only")

    def list_objects_v2(self, **kwargs: object) -> dict[str, object]:
        raise AssertionError("the mirror is not listed")


def record_builds(monkeypatch: pytest.MonkeyPatch) -> Built:
    """Record every transport :mod:`data_platform_access.raw` builds from now on."""
    built = Built()

    class Recording(RegistryTransport):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            built.registry.append(self)

    def from_boto3(**kwargs: object) -> S3BlobStore:
        built.mirror.append(kwargs)
        return S3BlobStore(MirrorClient(built), "example-mirror")

    monkeypatch.setattr(raw_module, "RegistryTransport", Recording)
    monkeypatch.setattr(S3BlobStore, "from_boto3", from_boto3)
    return built
