"""Tables of an example base published as MongoDB serving copies, with connectors' own code.

:func:`publish_documents` publishes every table of a base that :func:`support.curated_archive.
build_archive` published, exactly as a publisher does: the lakehouse's ``source_from_catalog``
reads the ``SourceTable`` from the archived Parquet, connectors' ``DocumentPlan.build`` plans it
and connectors' ``publish`` writes it through one ``MongoDocumentStore`` and verifies it through
another (a separate session), before it records the acceptance in the ledger. The stores run
over a :class:`support.fake_mongo.Server`. :func:`placed_documents` lists the tables in a
placement catalogue: canonical at :data:`support.placed_archive.P1`, and served as documents at
:data:`PROVIDER`, whose receipt verified the content hash. :func:`target_environment` holds the
local settings of both providers.

Every name and value is an example: no real host, user, password or database.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from data_platform_connectors.document.mongodb.settings import resolve_mongodb
from data_platform_connectors.document.mongodb.store import MongoDocumentStore
from data_platform_connectors.document.publication import DocumentPlan, publish
from data_platform_lakehouse.archive.source import source_from_catalog

from data_platform_access.placements import Location, TablePlacement
from data_platform_access.targets import TARGETS_VARIABLE, target_variable
from support.curated_archive import DATASETS, Published
from support.fake_mongo import Server
from support.placed_archive import (
    P1,
    location,
    provider_copy,
    publish_placements,
    rows_location,
    table_content,
)

PROVIDER = "example-docs"
"""The example provider of the MongoDB serving copies."""
ENGINE = "mongodb"
FORMAT = "documents"
DATABASE = "example_db"
MONGODB_SETTINGS = {
    "MONGODB_HOST": "example-cluster.example.mongodb.net",
    "MONGODB_USERNAME": "example-reader",
    "MONGODB_PASSWORD": "example-password",
    "MONGODB_DATABASE": DATABASE,
}
"""Example connectors MongoDB settings, as Atlas's canonical parts (a database user)."""
LOCAL_SETTINGS = {"MONGODB_URI": "mongodb://localhost:27017/", "MONGODB_DATABASE": DATABASE}
"""Example settings of a local deployment without a database user."""
SECRETS = (
    "example-cluster",
    "mongodb.net",
    "example-reader",
    "example-password",
    DATABASE,
    "localhost",
    "27017",
    "mongodb://",
)
"""What the settings hold, which no message may show."""


def clock() -> str:
    return "2026-12-08T00:00:00+00:00"


def documents_location(provider_id: str, content_sha256: str) -> Location:
    """A MongoDB serving copy at ``provider_id`` whose receipt verified ``content_sha256``."""
    return rows_location(provider_id, content_sha256, engine=ENGINE, format=FORMAT)


def publish_documents(
    base: Published,
    server: Server,
    settings: Mapping[str, str] = MONGODB_SETTINGS,
    datasets: Iterable[str] = DATASETS,
) -> dict[str, DocumentPlan]:
    """Publish each table of ``base`` into ``server`` with connectors' ``publish``; the plans."""
    resolved = resolve_mongodb(environ=dict(settings))
    return publish_with(
        base, lambda: MongoDocumentStore(resolved, driver=server.driver()), datasets
    )


def publish_with(
    base: Published,
    store: Callable[[], MongoDocumentStore],
    datasets: Iterable[str] = DATASETS,
) -> dict[str, DocumentPlan]:
    """Publish each table of ``base`` with connectors' ``publish``, through stores ``store``
    opens (a writer, then a separate verifying reader); the plans, by dataset ID."""
    plans: dict[str, DocumentPlan] = {}
    for dataset in datasets:
        source, _ = source_from_catalog(
            dataset,
            base.catalog_sha256,
            base.parquet(dataset),
            backend="cache",
            cache_root=base.archive,
        )
        plan = DocumentPlan.build(source)
        with store() as writer, store() as reader:
            receipt = publish(plan, writer, reader, clock=clock)
        assert receipt.status == "published", receipt.describe()
        plans[dataset] = plan
    return plans


@dataclass(frozen=True)
class PlacedDocuments:
    base: Published
    version: str
    """The placement catalogue: every table canonical at P1, and as documents at PROVIDER."""
    p1: Path
    plans: dict[str, DocumentPlan]


def placed_documents(
    base: Published, root: Path, plans: dict[str, DocumentPlan]
) -> PlacedDocuments:
    """List every table of ``base`` canonical at P1 and as documents at :data:`PROVIDER`."""
    p1 = provider_copy(base, root / P1)
    tables = []
    for dataset in DATASETS:
        sha256, content = base.parquet(dataset), table_content(base, dataset)
        assert content == plans[dataset].content_sha256  # one hash, computed twice
        located = (location(P1, sha256), documents_location(PROVIDER, content))
        tables.append(TablePlacement(dataset, sha256, located, content))
    return PlacedDocuments(base, publish_placements(base, tables), p1, plans)


def target_environment(
    placed: PlacedDocuments, settings: Mapping[str, str] = MONGODB_SETTINGS
) -> dict[str, str]:
    """P1 a local directory, PROVIDER ``mongodb:reader`` with ``settings``."""
    return {
        TARGETS_VARIABLE: f"{P1},{PROVIDER}",
        target_variable(P1): f"local:{placed.p1}",
        target_variable(PROVIDER): "mongodb:reader",
        **settings,
    }
