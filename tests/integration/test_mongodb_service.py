"""A9 against a real MongoDB: connectors publishes, access reads under ``remote``, read-only.

Runs only in CI's ``mongodb`` job, which starts a ``mongo:7`` service container on the runner
and sets ``DATA_PLATFORM_ACCESS_MONGODB_SERVICE=1``, ``MONGODB_URI`` (a literal URI of the
local service, without a user) and ``MONGODB_DATABASE``; skipped everywhere else, and never run
against a hosted deployment (connectors' settings accept a literal URI only for a local host).

The tables of an example base are published with connectors' own ``publish``, through its
``MongoDocumentStore`` over PyMongo, into a database of the test's own (dropped afterwards),
and listed in a placement catalogue as in Scenario C. ``client.documents.find`` and ``load``
then read them under ``remote``: the published documents, verified, with only read commands
sent (PyMongo's command monitoring records them). One changed document is
``VerificationFailed``. Only the service's local address may be reached while access reads.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from data_platform_connectors.document.mongodb.settings import DATABASE as DATABASE_SETTING
from data_platform_connectors.document.mongodb.settings import URI, resolve_mongodb
from data_platform_connectors.document.mongodb.store import MongoDocumentStore
from support.curated_archive import COUNTS, DATASETS, build_archive
from support.document_archive import PROVIDER, placed_documents, publish_with, target_environment
from support.network_guard import network_guard

from data_platform_access.cache import CacheConfig
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import VerificationFailed
from data_platform_access.router import Router
from data_platform_access.targets import Targets

SERVICE = "DATA_PLATFORM_ACCESS_MONGODB_SERVICE"
pytestmark = [
    pytest.mark.mongodb_service,
    pytest.mark.skipif(
        os.environ.get(SERVICE) != "1" or not os.environ.get(URI),
        reason=f"needs CI's MongoDB service ({SERVICE}=1 and {URI})",
    ),
]
LOCAL = ("127.0.0.1", "localhost", "::1")
"""The service's addresses: the only ones a read may reach."""
WRITES = frozenset(
    {
        "insert",
        "update",
        "delete",
        "findAndModify",
        "create",
        "drop",
        "dropDatabase",
        "createIndexes",
        "dropIndexes",
        "collMod",
        "renameCollection",
        "bulkWrite",
    }
)
"""The commands that write or change a deployment, none of which a read may send."""


@pytest.fixture
def commands() -> Iterator[list[str]]:
    """Every command name PyMongo sends from now on, until the test ends."""
    pytest.importorskip("pymongo")
    from pymongo import monitoring

    names: list[str] = []
    active = [True]

    class Recorder(monitoring.CommandListener):
        def started(self, event: monitoring.CommandStartedEvent) -> None:
            if active[0]:
                names.append(event.command_name)

        def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
            pass

        def failed(self, event: monitoring.CommandFailedEvent) -> None:
            pass

    monitoring.register(Recorder())  # PyMongo has no unregister: it is switched off instead
    yield names
    active[0] = False


@pytest.fixture
def service() -> Iterator[dict[str, str]]:
    """The service's settings, with a database of this test's own, dropped afterwards."""
    pytest.importorskip("pymongo")
    from pymongo import MongoClient

    prefix = os.environ.get(DATABASE_SETTING) or "dpa_ci"
    settings = {URI: os.environ[URI], DATABASE_SETTING: f"{prefix}_{uuid.uuid4().hex[:12]}"}
    resolve_mongodb(environ=settings)  # a local deployment, or the test stops here
    yield settings
    client: MongoClient[dict[str, Any]]
    with MongoClient(settings[URI], serverSelectionTimeoutMS=10_000) as client:
        client.drop_database(settings[DATABASE_SETTING])


def test_connectors_publishes_and_access_reads_the_verified_documents(
    tmp_path: Path, service: dict[str, str], commands: list[str]
) -> None:
    base = build_archive(tmp_path / "work", tmp_path / "archive")
    resolved = resolve_mongodb(environ=service)
    plans = publish_with(base, lambda: MongoDocumentStore(resolved))
    placed = placed_documents(base, tmp_path / "providers", plans)
    environ = target_environment(placed, service)

    def client(name: str) -> DataClient:
        return DataClient(
            cache=CacheConfig(raw_dir=tmp_path / name / "raw", curated_dir=tmp_path / name / "c"),
            archive=ArchiveLocation.local(base.archive),
            router=Router(Targets(environ)),
        )

    commands.clear()
    remote = client("remote")
    with network_guard(LOCAL) as guard:
        for dataset in DATASETS:
            found = remote.documents.find(
                dataset, version=placed.version, limit=1000, policy="remote", provider=PROVIDER
            )
            (record,) = found.records
            assert (record.provider_id, record.role, record.least_privilege) == (
                PROVIDER,
                "serving",
                None,
            )
            expected = sorted(
                plans[dataset].documents, key=lambda item: json.loads(str(item["_id"]))
            )
            assert list(found.value.documents) == expected
            served = remote.load(
                dataset, version=placed.version, policy="remote", provider=PROVIDER
            )
            canonical = client(dataset).load(dataset, version=placed.version)
            assert served.value.to_pydict() == canonical.value.to_pydict()
    assert guard.blocked == []
    assert "find" in commands and not WRITES & set(commands), commands

    # One changed document: the copy no longer verifies.
    from pymongo import MongoClient
    from pymongo.collection import Collection

    admin: MongoClient[dict[str, Any]]
    with MongoClient(service[URI], serverSelectionTimeoutMS=10_000) as admin:
        stored: Collection[dict[str, Any]]
        stored = admin[service[DATABASE_SETTING]][plans[COUNTS].collection]
        first = stored.find_one({})
        assert first is not None
        stored.update_one({"_id": first["_id"]}, {"$set": {"count": int(first["count"]) + 1}})
    with network_guard(LOCAL), pytest.raises(VerificationFailed) as raised:
        client("changed").documents.find(
            COUNTS, version=placed.version, policy="remote", provider=PROVIDER
        )
    assert service[URI] not in str(raised.value)
    assert service[DATABASE_SETTING] not in str(raised.value)
