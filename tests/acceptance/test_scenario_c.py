"""Scenario C: a pinned table read as documents from a verified MongoDB serving copy.

A publisher publishes every table of a generic Silver base as MongoDB documents with
data-platform-connectors' own code (``DocumentPlan.build`` and ``publish``, through connectors'
``MongoDocumentStore`` over an in-memory server: a writer session, then a separate verifying
one, then the ledger), and lists the copies in a placement catalogue: each table canonical at
P1 (a local directory) and served as documents at ``example-docs`` (``mongodb``/``documents``),
with a receipt that verified its content hash. A research project then reads pages of documents
through ``client.documents.find`` under ``remote`` and ``preferred``: the same documents, pages
and tokens as the canonical Parquet gives, with metadata naming the serving copy. A changed
document, another validator, an extra document and a ledger that records other content or
another base catalogue are each ``VerificationFailed``, all but the first before any document
is read. The server records every
operation: only reads reach it, and the filter never does. Sockets are blocked throughout.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from data_platform_connectors.document.publication import LEDGER
from support.curated_archive import COUNTS, DATASETS, OBSERVATIONS, Published, build_archive
from support.document_archive import (
    DATABASE,
    PROVIDER,
    SECRETS,
    PlacedDocuments,
    placed_documents,
    publish_documents,
    target_environment,
)
from support.fake_mongo import READS, Server, use_driver
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import P1, isolated_providers, placed, publish_placements

from data_platform_access.cache import CacheConfig
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.documents import DocumentPage
from data_platform_access.errors import AccessError, VerificationFailed
from data_platform_access.result import Retrieved
from data_platform_access.router import Health, Router
from data_platform_access.targets import Targets


@dataclass
class Scenario:
    placed: PlacedDocuments
    server: Server
    environ: dict[str, str]

    @property
    def version(self) -> str:
        return self.placed.version

    def collection(self, dataset: str) -> str:
        return self.placed.plans[dataset].collection

    def ledger(self, dataset: str) -> dict[str, Any]:
        entries = self.server.documents(DATABASE, LEDGER)
        return entries[self.placed.plans[dataset].ledger_id]


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> Published:
    root = tmp_path_factory.mktemp("scenario-c")
    return build_archive(root / "work", root / "archive")


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def scenario(base: Published, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Scenario:
    isolated_providers(monkeypatch)
    server = Server()
    plans = publish_documents(base, server)
    placed = placed_documents(base, tmp_path / "providers", plans)
    use_driver(monkeypatch, server)
    server.calls.clear()  # from here on, only what access does
    return Scenario(placed, server, target_environment(placed))


def _client(root: Path, scenario: Scenario, *, healthy: bool = False) -> DataClient:
    health = {PROVIDER: Health.HEALTHY} if healthy else {}
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(scenario.placed.base.archive),
        router=Router(Targets(scenario.environ), health=health),
    )


def _remote(client: DataClient, scenario: Scenario, dataset: str, **query: Any) -> Any:
    return client.documents.find(
        dataset, version=scenario.version, policy="remote", provider=PROVIDER, **query
    )


def _pages(
    client: DataClient, scenario: Scenario, dataset: str, **query: Any
) -> list[Retrieved[DocumentPage]]:
    """Every page of one query, following its tokens."""
    pages = [client.documents.find(dataset, version=scenario.version, **query)]
    while (token := pages[-1].value.next_page_token) is not None:
        pages.append(
            client.documents.find(dataset, version=scenario.version, page_token=token, **query)
        )
    return pages


def _expected(scenario: Scenario, dataset: str) -> list[dict[str, object]]:
    """The documents connectors published, in key order."""
    plan = scenario.placed.plans[dataset]
    return sorted(plan.documents, key=lambda item: json.loads(str(item["_id"])))


def _never_shown(error: AccessError, *values: object) -> None:
    text = f"{error} {error!r}"
    for secret in (*SECRETS, *(str(value) for value in values)):
        assert secret not in text, text


def _reads_only(server: Server) -> None:
    assert server.writes() == [] and server.operations() <= READS


# Verified reads under remote and preferred ----------------------------------------------------


@pytest.mark.parametrize("dataset", DATASETS)
def test_remote_reads_pages_of_the_verified_serving_copy(
    tmp_path: Path, scenario: Scenario, dataset: str
) -> None:
    client = _client(tmp_path / "remote", scenario)
    pages = _pages(client, scenario, dataset, limit=2, policy="remote", provider=PROVIDER)
    expected_documents = _expected(scenario, dataset)
    total = len(expected_documents)
    assert total >= 2
    assert [len(page.value.documents) for page in pages] == [
        min(2, total - start) for start in range(0, total, 2)
    ]
    assert {page.value.total for page in pages} == {total}
    assert [doc for page in pages for doc in page.value.documents] == expected_documents
    for page in pages:
        assert page.describe()["metadata"] == {
            "schema_version": 2,
            "dataset_id": dataset,
            "catalog_sha256": scenario.version,
            "artifact_sha256": scenario.placed.base.parquet(dataset),
            "content_sha256": scenario.placed.plans[dataset].content_sha256,
            "size_bytes": scenario.placed.base.size(dataset),
            "policy": "remote",
            "provider_id": PROVIDER,
            "role": "serving",
            "transport": "archive",
            "from_cache": False,
            "verified": True,
            "least_privilege": False,
        }
    # The same pages and tokens as the canonical Parquet gives: one contract, one key order.
    canonical = _client(tmp_path / "canonical", scenario)
    expected = _pages(canonical, scenario, dataset, limit=2, policy="canonical")
    assert [page.value for page in pages] == [page.value for page in expected]
    assert expected[0].records[0].provider_id == P1
    # Each page read the whole collection, through the ledger, and only read.
    collection = scenario.collection(dataset)
    finds = [call for call in scenario.server.calls if call[0] == "find"]
    assert finds == [("find", collection, '{"filter": {}, "projection": null}')] * len(pages)
    _reads_only(scenario.server)


def test_load_of_the_serving_copy_equals_the_canonical_read(
    tmp_path: Path, scenario: Scenario
) -> None:
    client = _client(tmp_path / "remote", scenario)
    for dataset in DATASETS:
        served = client.load(dataset, version=scenario.version, policy="remote", provider=PROVIDER)
        assert served.records[0].provider_id == PROVIDER
        canonical = _client(tmp_path / dataset, scenario).load(dataset, version=scenario.version)
        assert canonical.records[0].provider_id == P1
        expected: pa.Table = canonical.value
        # A7b's serving reads build the declared names and types (not the Parquet's nullability).
        assert served.value.schema.names == expected.schema.names
        assert served.value.schema.types == expected.schema.types
        assert served.value.to_pydict() == expected.to_pydict()
    _reads_only(scenario.server)


def test_preferred_reads_the_healthy_serving_copy(tmp_path: Path, scenario: Scenario) -> None:
    client = _client(tmp_path, scenario, healthy=True)
    result = client.documents.find(OBSERVATIONS, version=scenario.version, policy="preferred")
    (record,) = result.records
    assert (record.provider_id, record.role, record.policy) == (PROVIDER, "serving", "preferred")
    assert list(result.value.documents) == _expected(scenario, OBSERVATIONS)
    assert result.value.next_page_token is None and result.value.total == 2
    _reads_only(scenario.server)


def test_the_filter_and_projection_never_reach_the_store(
    tmp_path: Path, scenario: Scenario
) -> None:
    client = _client(tmp_path, scenario)
    whole = _remote(client, scenario, COUNTS)
    unfiltered = list(scenario.server.calls)
    scenario.server.calls.clear()
    query = {"filter": {"region": "north"}, "projection": ["count"], "limit": 1}
    first = _remote(client, scenario, COUNTS, **query)
    assert scenario.server.calls == unfiltered
    assert first.value.total == 2 and len(first.value.documents) == 1
    north = [doc for doc in whole.value.documents if doc["region"] == "north"]
    assert list(first.value.documents) == [{"_id": north[0]["_id"], "count": north[0]["count"]}]
    token = first.value.next_page_token
    assert token is not None
    second = _remote(client, scenario, COUNTS, page_token=token, **query)
    assert list(second.value.documents) == [{"_id": north[1]["_id"], "count": north[1]["count"]}]
    assert second.value.next_page_token is None
    _reads_only(scenario.server)


def test_a_page_token_of_another_query_version_or_dataset_is_refused_before_reading(
    tmp_path: Path, scenario: Scenario
) -> None:
    client = _client(tmp_path, scenario)
    page = _remote(client, scenario, COUNTS, limit=1, filter={"year": 2020})
    token = page.value.next_page_token
    assert token is not None
    other = publish_placements(
        scenario.placed.base, placed(scenario.placed.base, (P1, "canonical"))
    )
    scenario.server.calls.clear()
    for dataset, version, query in (
        (COUNTS, scenario.version, {"filter": {"year": 2021}}),
        (COUNTS, scenario.version, {"filter": {"year": 2020}, "projection": ["count"]}),
        (COUNTS, scenario.version, {}),
        (OBSERVATIONS, scenario.version, {"filter": {"year": 2020}}),
        (COUNTS, other, {"filter": {"year": 2020}}),
    ):
        with pytest.raises(ValueError, match="another query"):
            client.documents.find(
                dataset,
                version=version,
                page_token=token,
                limit=1,
                policy="remote",
                provider=PROVIDER,
                **query,
            )
    assert scenario.server.calls == []
    # The token itself holds an offset and a hash of the query: no host, collection or setting.
    text = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode("ascii")
    decoded = json.loads(text)
    assert set(decoded) == {"offset", "query"} and decoded["offset"] == 1
    assert len(decoded["query"]) == 64
    for secret in (*SECRETS, scenario.collection(COUNTS), PROVIDER, LEDGER):
        assert secret not in text


# Copies that do not verify ----------------------------------------------------------------------


def _refused(tmp_path: Path, scenario: Scenario) -> VerificationFailed:
    client = _client(tmp_path / "remote", scenario)
    with pytest.raises(VerificationFailed) as raised:
        _remote(client, scenario, COUNTS)
    _never_shown(raised.value)
    assert raised.value.locations[-1] == f"location {PROVIDER} (serving, mongodb/documents)"
    # Under preferred, the copy that fails is a failed location: P1's canonical Parquet is read.
    preferred = _client(tmp_path / "preferred", scenario, healthy=True)
    result = preferred.documents.find(COUNTS, version=scenario.version, policy="preferred")
    assert result.records[0].provider_id == P1
    assert list(result.value.documents) == _expected(scenario, COUNTS)
    _reads_only(scenario.server)
    return raised.value


def _remote_calls(server: Server) -> list[tuple[str, str, str]]:
    """The operations of the first read: the remote one, up to its store's close."""
    return server.calls[: server.calls.index(("close", "", "{}")) + 1]


def _read_collection(calls: list[tuple[str, str, str]], collection: str) -> bool:
    return any(call[0] == "find" and call[1] == collection for call in calls)


def test_one_changed_document_is_refused(tmp_path: Path, scenario: Scenario) -> None:
    documents = scenario.server.documents(DATABASE, scenario.collection(COUNTS))
    changed = next(iter(documents.values()))
    changed["count"] = 987654
    error = _refused(tmp_path, scenario)
    assert "do not verify" in str(error) and error.policy == "remote"
    _never_shown(error, 987654)


def test_another_validator_is_refused_before_any_document_is_read(
    tmp_path: Path, scenario: Scenario
) -> None:
    collection = scenario.collection(COUNTS)
    validator = scenario.server.validators[(DATABASE, collection)]
    validator["properties"]["count"] = {"bsonType": ["long", "null"]}
    error = _refused(tmp_path, scenario)
    assert "validator of its collection differs" in str(error)
    assert "no document was read" in str(error)
    assert not _read_collection(_remote_calls(scenario.server), collection)


def test_an_extra_document_is_refused_before_any_document_is_read(
    tmp_path: Path, scenario: Scenario
) -> None:
    collection = scenario.collection(COUNTS)
    documents = scenario.server.documents(DATABASE, collection)
    documents['["west",2022]'] = {
        "_id": '["west",2022]',
        "region": "west",
        "year": 2022,
        "count": 1,
    }
    error = _refused(tmp_path, scenario)
    assert "holds 4 document(s) where the table declares 3" in str(error)
    assert not _read_collection(_remote_calls(scenario.server), collection)


def test_a_ledger_that_records_other_content_is_refused_before_reading(
    tmp_path: Path, scenario: Scenario
) -> None:
    scenario.ledger(COUNTS)["content_sha256"] = "0" * 64
    error = _refused(tmp_path, scenario)
    assert "records other content" in str(error) and "no document was read" in str(error)
    # The remote read asked the ledger for exactly this pin, and nothing else.
    ledger_id = scenario.placed.plans[COUNTS].ledger_id
    remote_calls = _remote_calls(scenario.server)
    assert [call[:2] for call in remote_calls] == [
        ("connect", ""),
        ("find_one", LEDGER),
        ("close", ""),
    ]
    assert json.loads(remote_calls[1][2])["filter"] == {"_id": ledger_id}


def test_a_ledger_that_records_another_base_catalogue_is_refused_before_reading(
    tmp_path: Path, scenario: Scenario
) -> None:
    scenario.ledger(COUNTS)["catalog_sha256"] = "0" * 64
    error = _refused(tmp_path, scenario)
    assert "another base catalogue" in str(error) and "no document was read" in str(error)
    assert [call[:2] for call in _remote_calls(scenario.server)] == [
        ("connect", ""),
        ("find_one", LEDGER),
        ("close", ""),
    ]
